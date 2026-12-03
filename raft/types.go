// Package raft is a from-scratch implementation of the Raft consensus
// algorithm (Ongaro & Ousterhout, 2014) with pre-vote and log compaction.
//
// The core is a pure, single threaded state machine: it has no goroutines, no
// clock and no network. Time moves forward only when the caller calls Tick,
// and messages only arrive when the caller calls Step. Everything the node
// wants to do (send messages, apply committed entries) comes back out of
// Ready. This is the same design as etcd's raft, and it is what makes the
// deterministic simulation tests in package sim possible.
package raft

import "fmt"

// NodeID identifies a node. 0 means "none".
type NodeID uint64

const None NodeID = 0

type Entry struct {
	Term  uint64
	Index uint64
	Data  []byte // nil for the no-op a new leader appends
}

type Snapshot struct {
	Index uint64 // last log index the snapshot covers
	Term  uint64 // term of that entry
	Data  []byte // opaque state machine bytes
}

type MsgType uint8

const (
	MsgPreVote MsgType = iota
	MsgPreVoteResp
	MsgVote
	MsgVoteResp
	MsgApp     // AppendEntries, also used as the heartbeat
	MsgAppResp // AppendEntries response
	MsgSnap    // InstallSnapshot
)

func (t MsgType) String() string {
	switch t {
	case MsgPreVote:
		return "PreVote"
	case MsgPreVoteResp:
		return "PreVoteResp"
	case MsgVote:
		return "Vote"
	case MsgVoteResp:
		return "VoteResp"
	case MsgApp:
		return "App"
	case MsgAppResp:
		return "AppResp"
	case MsgSnap:
		return "Snap"
	}
	return fmt.Sprintf("MsgType(%d)", uint8(t))
}

// Message is the single wire type. Which fields matter depends on Type:
//
//	Vote/PreVote: Index, LogTerm = candidate's last log index and term
//	App:          Index, LogTerm = prevLogIndex, prevLogTerm; Entries; Commit
//	AppResp:      Index = follower's last matching index on success
//	              Reject + RejectHint = where the leader should retry
//	Snap:         Snapshot
type Message struct {
	Type       MsgType
	From, To   NodeID
	Term       uint64
	LogTerm    uint64
	Index      uint64
	Entries    []Entry
	Commit     uint64
	Reject     bool
	RejectHint uint64
	Snapshot   *Snapshot
}

type StateType uint8

const (
	StateFollower StateType = iota
	StatePreCandidate
	StateCandidate
	StateLeader
)

func (s StateType) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[s]
}

// Ready is everything the node needs the application to do. The caller must
// send Messages, restore Snapshot if non-nil, then apply CommittedEntries in
// order. State changes are written to Storage before Ready is returned, so
// messages are always sent after the state they depend on is durable.
type Ready struct {
	Messages         []Message
	Snapshot         *Snapshot
	CommittedEntries []Entry
}

func (rd Ready) Empty() bool {
	return len(rd.Messages) == 0 && rd.Snapshot == nil && len(rd.CommittedEntries) == 0
}
