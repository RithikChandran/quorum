// Package kv is the replicated state machine that sits on top of Raft: a
// string key-value store with client sessions for exactly-once semantics.
//
// Why sessions: a client sends PUT x=1, the leader commits it, then crashes
// before replying. The client times out and retries on the new leader. Without
// deduplication the write would be applied twice. Each command carries
// (ClientID, Seq) and the store remembers the last Seq and result per client,
// so a retry returns the original result instead of re-executing.
package kv

import (
	"encoding/json"
	"fmt"
)

type OpKind uint8

const (
	OpGet OpKind = iota
	OpPut
	OpAppend
	OpCAS // compare-and-swap: set Value if current == Expect
)

func (k OpKind) String() string {
	return [...]string{"get", "put", "append", "cas"}[k]
}

type Command struct {
	ClientID uint64 `json:"c"`
	Seq      uint64 `json:"s"`
	Kind     OpKind `json:"k"`
	Key      string `json:"key"`
	Value    string `json:"v,omitempty"`
	Expect   string `json:"e,omitempty"`
}

type Result struct {
	Value string `json:"v"`  // value after a write, or value read
	OK    bool   `json:"ok"` // CAS success; true for other ops
}

func (c Command) Encode() []byte {
	b, err := json.Marshal(c)
	if err != nil {
		panic(err)
	}
	return b
}

func Decode(b []byte) (Command, error) {
	var c Command
	err := json.Unmarshal(b, &c)
	return c, err
}

type session struct {
	Seq    uint64 `json:"s"`
	Result Result `json:"r"`
}

type Store struct {
	data     map[string]string
	sessions map[uint64]session
}

func New() *Store {
	return &Store{data: map[string]string{}, sessions: map[uint64]session{}}
}

// Apply executes a committed command. It must be deterministic: every replica
// applies the same commands in the same order and ends in the same state.
func (s *Store) Apply(c Command) Result {
	// ClientID 0 means "no session" (one-off requests that do not retry).
	if sess, ok := s.sessions[c.ClientID]; ok && c.ClientID != 0 && c.Seq <= sess.Seq {
		// Duplicate (a retry of something already applied).
		return sess.Result
	}
	var res Result
	switch c.Kind {
	case OpGet:
		res = Result{Value: s.data[c.Key], OK: true}
	case OpPut:
		s.data[c.Key] = c.Value
		res = Result{Value: c.Value, OK: true}
	case OpAppend:
		s.data[c.Key] += c.Value
		res = Result{Value: s.data[c.Key], OK: true}
	case OpCAS:
		if s.data[c.Key] == c.Expect {
			s.data[c.Key] = c.Value
			res = Result{Value: c.Value, OK: true}
		} else {
			res = Result{Value: s.data[c.Key], OK: false}
		}
	default:
		panic(fmt.Sprintf("kv: unknown op %d", c.Kind))
	}
	if c.ClientID != 0 {
		s.sessions[c.ClientID] = session{Seq: c.Seq, Result: res}
	}
	return res
}

func (s *Store) Get(key string) (string, bool) {
	v, ok := s.data[key]
	return v, ok
}

func (s *Store) Len() int { return len(s.data) }

type image struct {
	Data     map[string]string  `json:"data"`
	Sessions map[uint64]session `json:"sessions"`
}

func (s *Store) Snapshot() []byte {
	b, err := json.Marshal(image{s.data, s.sessions})
	if err != nil {
		panic(err)
	}
	return b
}

func (s *Store) Restore(b []byte) error {
	img := image{}
	if len(b) > 0 {
		if err := json.Unmarshal(b, &img); err != nil {
			return err
		}
	}
	if img.Data == nil {
		img.Data = map[string]string{}
	}
	if img.Sessions == nil {
		img.Sessions = map[uint64]session{}
	}
	s.data, s.sessions = img.Data, img.Sessions
	return nil
}

// Equal reports whether two replicas hold identical state.
func (s *Store) Equal(o *Store) bool {
	if len(s.data) != len(o.data) || len(s.sessions) != len(o.sessions) {
		return false
	}
	for k, v := range s.data {
		if ov, ok := o.data[k]; !ok || ov != v {
			return false
		}
	}
	for k, v := range s.sessions {
		if o.sessions[k] != v {
			return false
		}
	}
	return true
}
