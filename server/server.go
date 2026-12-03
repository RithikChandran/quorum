// Package server runs one quorum node for real: a single goroutine owns the
// Raft state machine and feeds it ticks, network messages and client
// proposals. HTTP handlers never touch Raft directly; they send a proposal
// to the loop and wait for the committed result.
package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/RithikChandran/quorum/kv"
	"github.com/RithikChandran/quorum/raft"
	"github.com/RithikChandran/quorum/transport"
)

type Config struct {
	ID       raft.NodeID
	RaftAddr map[raft.NodeID]string
	HTTPAddr map[raft.NodeID]string
	DataDir  string
	Tick     time.Duration
	// Take a snapshot and compact the log every N applied entries.
	SnapshotEvery uint64
}

type proposal struct {
	data  []byte
	reply chan result
}

type result struct {
	res kv.Result
	err error
}

type waiter struct {
	term  uint64
	reply chan result
}

type status struct {
	ID       raft.NodeID `json:"id"`
	State    string      `json:"state"`
	Term     uint64      `json:"term"`
	Leader   raft.NodeID `json:"leader"`
	Commit   uint64      `json:"commit"`
	Applied  uint64      `json:"applied"`
	LastIdx  uint64      `json:"last_index"`
	FirstIdx uint64      `json:"first_index"`
	Keys     int         `json:"keys"`
}

type Server struct {
	cfg   Config
	r     *raft.Raft
	store *raft.Storage
	kv    *kv.Store
	tr    *transport.TCP

	props    chan proposal
	statusCh chan chan status
	waiters  map[uint64]waiter // log index -> client waiting on it
}

var ErrNotLeader = errors.New("not leader")

func New(cfg Config) (*Server, error) {
	if cfg.Tick == 0 {
		cfg.Tick = 50 * time.Millisecond
	}
	if cfg.SnapshotEvery == 0 {
		cfg.SnapshotEvery = 1000
	}
	store, err := loadStorage(cfg.statePath())
	if err != nil {
		return nil, err
	}
	peers := make([]raft.NodeID, 0, len(cfg.RaftAddr))
	for id := range cfg.RaftAddr {
		peers = append(peers, id)
	}
	tr, err := transport.Listen(cfg.ID, cfg.RaftAddr)
	if err != nil {
		return nil, err
	}
	s := &Server{
		cfg:      cfg,
		store:    store,
		r:        raft.New(raft.Config{ID: cfg.ID, Peers: peers, ElectionTick: 10, HeartbeatTick: 2, Seed: time.Now().UnixNano()}, store),
		kv:       kv.New(),
		tr:       tr,
		props:    make(chan proposal, 256),
		statusCh: make(chan chan status),
		waiters:  map[uint64]waiter{},
	}
	if err := s.kv.Restore(store.Snapshot().Data); err != nil {
		return nil, err
	}
	return s, nil
}

// Run is the node loop. Everything that touches Raft happens here.
func (s *Server) Run() {
	ticker := time.NewTicker(s.cfg.Tick)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.r.Tick()
		case m := <-s.tr.Inbox():
			s.r.Step(m)
		case p := <-s.props:
			idx, term, ok := s.r.Propose(p.data)
			if !ok {
				p.reply <- result{err: ErrNotLeader}
			} else {
				s.waiters[idx] = waiter{term, p.reply}
			}
		case ch := <-s.statusCh:
			ch <- s.status()
		}
		s.handleReady()
	}
}

func (s *Server) handleReady() {
	for {
		rd := s.r.Ready()
		if rd.Empty() {
			break
		}
		// 1. Make state durable BEFORE telling anyone about it.
		if s.store.Dirty {
			if err := saveStorage(s.cfg.statePath(), s.store); err != nil {
				log.Fatalf("persist: %v", err) // a node that cannot persist must stop
			}
			s.store.Dirty = false
		}
		// 2. Send.
		for _, m := range rd.Messages {
			s.tr.Send(m)
		}
		// 3. Apply.
		if rd.Snapshot != nil {
			if err := s.kv.Restore(rd.Snapshot.Data); err != nil {
				log.Fatalf("restore snapshot: %v", err)
			}
		}
		for _, e := range rd.CommittedEntries {
			s.apply(e)
		}
		if s.r.Applied() >= s.store.FirstIndex()+s.cfg.SnapshotEvery {
			s.r.Compact(s.r.Applied(), s.kv.Snapshot())
		}
	}
	if s.store.Dirty {
		if err := saveStorage(s.cfg.statePath(), s.store); err != nil {
			log.Fatalf("persist: %v", err)
		}
		s.store.Dirty = false
	}
}

func (s *Server) apply(e raft.Entry) {
	var res kv.Result
	if e.Data != nil {
		cmd, err := kv.Decode(e.Data)
		if err != nil {
			log.Fatalf("bad entry %d: %v", e.Index, err)
		}
		res = s.kv.Apply(cmd)
	}
	w, ok := s.waiters[e.Index]
	if !ok {
		return
	}
	delete(s.waiters, e.Index)
	if w.term != e.Term {
		// A different leader's entry landed at this index: ours was lost.
		w.reply <- result{err: errors.New("leadership changed, retry")}
		return
	}
	w.reply <- result{res: res}
}

func (s *Server) status() status {
	return status{
		ID: s.cfg.ID, State: s.r.State().String(), Term: s.r.Term(), Leader: s.r.Leader(),
		Commit: s.r.Commit(), Applied: s.r.Applied(), LastIdx: s.store.LastIndex(),
		FirstIdx: s.store.FirstIndex(), Keys: s.kv.Len(),
	}
}

// Do submits a command and waits for it to commit and apply.
func (s *Server) Do(cmd kv.Command, timeout time.Duration) (kv.Result, error) {
	reply := make(chan result, 1)
	select {
	case s.props <- proposal{cmd.Encode(), reply}:
	case <-time.After(timeout):
		return kv.Result{}, errors.New("node busy")
	}
	select {
	case r := <-reply:
		return r.res, r.err
	case <-time.After(timeout):
		return kv.Result{}, errors.New("timed out waiting for commit")
	}
}

// ---------------------------------------------------------------- HTTP API

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		ch := make(chan status, 1)
		s.statusCh <- ch
		writeJSON(w, http.StatusOK, <-ch)
	})
	mux.HandleFunc("/kv/", s.handleKV)
	return mux
}

func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/kv/")
	if key == "" {
		http.Error(w, "missing key", http.StatusBadRequest)
		return
	}
	cmd := kv.Command{Key: key}
	// Optional client session for exactly-once retries.
	fmt.Sscan(r.Header.Get("X-Client-Id"), &cmd.ClientID)
	fmt.Sscan(r.Header.Get("X-Seq"), &cmd.Seq)

	switch r.Method {
	case http.MethodGet:
		cmd.Kind = kv.OpGet // reads go through the log: linearizable
	case http.MethodPut:
		cmd.Kind, cmd.Value = kv.OpPut, readBody(r)
	case http.MethodPost:
		cmd.Value = readBody(r)
		switch r.URL.Query().Get("op") {
		case "append":
			cmd.Kind = kv.OpAppend
		case "cas":
			cmd.Kind, cmd.Expect = kv.OpCAS, r.URL.Query().Get("expect")
		default:
			http.Error(w, "op must be append or cas", http.StatusBadRequest)
			return
		}
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	res, err := s.Do(cmd, 3*time.Second)
	if errors.Is(err, ErrNotLeader) {
		ch := make(chan status, 1)
		s.statusCh <- ch
		st := <-ch
		if addr, ok := s.cfg.HTTPAddr[st.Leader]; ok && st.Leader != raft.None {
			http.Redirect(w, r, "http://"+addr+r.URL.RequestURI(), http.StatusTemporaryRedirect)
			return
		}
		http.Error(w, "no leader right now, retry", http.StatusServiceUnavailable)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"key": key, "value": res.Value, "ok": res.OK, "served_by": s.cfg.ID})
}

func readBody(r *http.Request) string {
	var b strings.Builder
	buf := make([]byte, 4096)
	for {
		n, err := r.Body.Read(buf)
		b.Write(buf[:n])
		if err != nil || b.Len() > 1<<20 {
			break
		}
	}
	return b.String()
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// ------------------------------------------------------------- persistence

func (c Config) statePath() string {
	return filepath.Join(c.DataDir, fmt.Sprintf("node-%d.json", c.ID))
}

func loadStorage(path string) (*raft.Storage, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return raft.NewStorage(), nil
	}
	if err != nil {
		return nil, err
	}
	var img raft.StorageImage
	if err := json.Unmarshal(b, &img); err != nil {
		return nil, fmt.Errorf("corrupt state file %s: %w", path, err)
	}
	return raft.ImportStorage(img), nil
}

// saveStorage writes the full durable state atomically: write a temp file,
// fsync it, rename over the old one, fsync the directory. A crash at any
// point leaves either the old state or the new one, never half of each.
func saveStorage(path string, st *raft.Storage) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.Marshal(st.Export())
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
