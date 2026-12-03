package raft

import (
	"math/rand"
	"sort"
)

type Config struct {
	ID    NodeID
	Peers []NodeID // every member, including ID

	// ElectionTick is the minimum number of ticks without hearing from a
	// leader before starting an election. The real timeout is randomized in
	// [ElectionTick, 2*ElectionTick) so nodes rarely split the vote.
	ElectionTick  int
	HeartbeatTick int

	// MaxEntriesPerMsg caps an AppendEntries batch.
	MaxEntriesPerMsg int

	// Seed for the election timeout randomizer (deterministic tests).
	Seed int64
}

// Raft is one member of a Raft group. Not safe for concurrent use: the owner
// serializes Tick, Step, Propose and Ready.
type Raft struct {
	id    NodeID
	peers []NodeID

	state StateType
	lead  NodeID
	store *Storage

	commit  uint64
	applied uint64

	votes map[NodeID]bool // granted (true) or rejected (false)

	// leader only
	next  map[NodeID]uint64
	match map[NodeID]uint64

	electionElapsed   int
	heartbeatElapsed  int
	electionTick      int
	heartbeatTick     int
	randomizedTimeout int
	maxBatch          int
	rng               *rand.Rand

	msgs        []Message
	pendingSnap *Snapshot
}

// New creates a node from (possibly non-empty) durable storage. After a
// crash, pass the same Storage back in: term, vote and log survive, while
// commit index and leadership are rediscovered.
func New(cfg Config, store *Storage) *Raft {
	if cfg.ElectionTick <= 0 {
		cfg.ElectionTick = 10
	}
	if cfg.HeartbeatTick <= 0 {
		cfg.HeartbeatTick = 1
	}
	if cfg.MaxEntriesPerMsg <= 0 {
		cfg.MaxEntriesPerMsg = 64
	}
	r := &Raft{
		id:            cfg.ID,
		peers:         append([]NodeID(nil), cfg.Peers...),
		store:         store,
		electionTick:  cfg.ElectionTick,
		heartbeatTick: cfg.HeartbeatTick,
		maxBatch:      cfg.MaxEntriesPerMsg,
		rng:           rand.New(rand.NewSource(cfg.Seed ^ int64(cfg.ID)*7919)),
	}
	snap := store.Snapshot()
	r.commit, r.applied = snap.Index, snap.Index
	r.becomeFollower(store.Term, None)
	return r
}

// ------------------------------------------------------------------ queries

func (r *Raft) ID() NodeID        { return r.id }
func (r *Raft) State() StateType  { return r.state }
func (r *Raft) Leader() NodeID    { return r.lead }
func (r *Raft) Term() uint64      { return r.store.Term }
func (r *Raft) Commit() uint64    { return r.commit }
func (r *Raft) Applied() uint64   { return r.applied }
func (r *Raft) Storage() *Storage { return r.store }
func (r *Raft) IsLeader() bool    { return r.state == StateLeader }
func (r *Raft) quorum() int       { return len(r.peers)/2 + 1 }

// ----------------------------------------------------------------- commands

// Tick advances logical time by one unit.
func (r *Raft) Tick() {
	switch r.state {
	case StateLeader:
		r.heartbeatElapsed++
		if r.heartbeatElapsed >= r.heartbeatTick {
			r.heartbeatElapsed = 0
			r.bcastAppend()
		}
	default:
		r.electionElapsed++
		if r.electionElapsed >= r.randomizedTimeout {
			r.electionElapsed = 0
			r.campaign(true)
		}
	}
}

// Propose appends data to the log if this node is the leader. It returns the
// index and term the entry was given; the entry is committed only once
// it shows up in CommittedEntries with that same term.
func (r *Raft) Propose(data []byte) (index, term uint64, ok bool) {
	if r.state != StateLeader {
		return 0, 0, false
	}
	e := Entry{Term: r.store.Term, Index: r.store.LastIndex() + 1, Data: data}
	r.store.Append([]Entry{e})
	r.match[r.id] = e.Index
	r.maybeCommit()
	r.bcastAppend()
	return e.Index, e.Term, true
}

// Compact tells Raft the application has snapshotted its state at index i.
func (r *Raft) Compact(i uint64, data []byte) {
	if i > r.applied {
		panic("raft: compact beyond applied index")
	}
	r.store.Compact(i, data)
}

// Ready drains pending work. The caller must handle all of it before the
// next call.
func (r *Raft) Ready() Ready {
	rd := Ready{Messages: r.msgs}
	r.msgs = nil
	if r.pendingSnap != nil {
		rd.Snapshot = r.pendingSnap
		r.pendingSnap = nil
	}
	if r.commit > r.applied {
		rd.CommittedEntries = r.store.Entries(r.applied+1, r.commit+1)
		r.applied = r.commit
	}
	return rd
}

// Step feeds one incoming message into the state machine.
func (r *Raft) Step(m Message) {
	term := r.store.Term
	switch {
	case m.Term > term:
		// A pre-vote request carries term+1 without the sender having
		// actually moved to that term, and a granted pre-vote response
		// echoes it back. Neither should push us into a new term.
		if m.Type == MsgPreVote || (m.Type == MsgPreVoteResp && !m.Reject) {
			break
		}
		if m.Type == MsgApp || m.Type == MsgSnap {
			r.becomeFollower(m.Term, m.From)
		} else {
			r.becomeFollower(m.Term, None)
		}
	case m.Term < term:
		// A stale leader (e.g. one that was partitioned away) needs to hear
		// our higher term so it steps down. Stale pre-vote requests get an
		// explicit rejection so the sender stops waiting.
		if m.Type == MsgApp || m.Type == MsgSnap {
			r.send(Message{To: m.From, Type: MsgAppResp, Term: term, Reject: true, RejectHint: m.Index})
		} else if m.Type == MsgPreVote {
			r.send(Message{To: m.From, Type: MsgPreVoteResp, Term: term, Reject: true})
		}
		return
	}

	switch m.Type {
	case MsgPreVote, MsgVote:
		r.handleVoteRequest(m)
	case MsgPreVoteResp, MsgVoteResp:
		r.handleVoteResponse(m)
	case MsgApp:
		r.handleAppend(m)
	case MsgSnap:
		r.handleSnapshot(m)
	case MsgAppResp:
		r.handleAppendResponse(m)
	}
}

// ----------------------------------------------------------- state changes

func (r *Raft) resetTimers() {
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.randomizedTimeout = r.electionTick + r.rng.Intn(r.electionTick)
}

func (r *Raft) becomeFollower(term uint64, lead NodeID) {
	if term != r.store.Term {
		r.store.SetHardState(term, None)
	}
	r.state = StateFollower
	r.lead = lead
	r.resetTimers()
}

func (r *Raft) becomeLeader() {
	r.state = StateLeader
	r.lead = r.id
	r.resetTimers()
	r.next = make(map[NodeID]uint64, len(r.peers))
	r.match = make(map[NodeID]uint64, len(r.peers))
	last := r.store.LastIndex()
	for _, p := range r.peers {
		r.next[p] = last + 1
		r.match[p] = 0
	}
	// A leader may only count replicas for entries from its own term
	// (Raft paper, Figure 8). Appending a no-op right away lets earlier
	// entries commit without waiting for a client write.
	r.Propose(nil)
}

// campaign starts an election. With pre-vote, a node first asks whether it
// COULD win without bumping its term. A node that was cut off from the
// cluster therefore cannot come back and force everyone into a new term.
func (r *Raft) campaign(pre bool) {
	r.lead = None
	r.votes = map[NodeID]bool{r.id: true}
	r.resetTimers()

	var typ MsgType
	var term uint64
	if pre {
		r.state = StatePreCandidate
		typ, term = MsgPreVote, r.store.Term+1
	} else {
		r.state = StateCandidate
		r.store.SetHardState(r.store.Term+1, r.id)
		typ, term = MsgVote, r.store.Term
	}
	if r.quorum() == 1 {
		r.winElection(pre)
		return
	}
	for _, p := range r.peers {
		if p == r.id {
			continue
		}
		r.send(Message{To: p, Type: typ, Term: term, Index: r.store.LastIndex(), LogTerm: r.store.LastTerm()})
	}
}

func (r *Raft) winElection(pre bool) {
	if pre {
		r.campaign(false)
	} else {
		r.becomeLeader()
	}
}

// ------------------------------------------------------------------ voting

func (r *Raft) logUpToDate(lastIndex, lastTerm uint64) bool {
	myTerm := r.store.LastTerm()
	return lastTerm > myTerm || (lastTerm == myTerm && lastIndex >= r.store.LastIndex())
}

func (r *Raft) handleVoteRequest(m Message) {
	var canVote bool
	if m.Type == MsgPreVote {
		// Grant only if we would really vote for them, and we have not heard
		// from a live leader within the minimum election timeout.
		leaderAlive := r.lead != None && r.electionElapsed < r.electionTick
		canVote = m.Term > r.store.Term && !leaderAlive
	} else {
		canVote = r.store.Vote == m.From || (r.store.Vote == None && r.lead == None)
	}

	respType := MsgVoteResp
	if m.Type == MsgPreVote {
		respType = MsgPreVoteResp
	}
	if canVote && r.logUpToDate(m.Index, m.LogTerm) {
		// Granted pre-votes echo the requested term so the candidate can
		// match them up; real votes are persisted before replying.
		r.send(Message{To: m.From, Type: respType, Term: m.Term})
		if m.Type == MsgVote {
			r.store.SetHardState(r.store.Term, m.From)
			r.electionElapsed = 0
		}
		return
	}
	r.send(Message{To: m.From, Type: respType, Term: r.store.Term, Reject: true})
}

func (r *Raft) handleVoteResponse(m Message) {
	if (m.Type == MsgPreVoteResp) != (r.state == StatePreCandidate) {
		return
	}
	if m.Type == MsgVoteResp && r.state != StateCandidate {
		return
	}
	r.votes[m.From] = !m.Reject
	granted, rejected := 0, 0
	for _, v := range r.votes {
		if v {
			granted++
		} else {
			rejected++
		}
	}
	switch {
	case granted >= r.quorum():
		r.winElection(m.Type == MsgPreVoteResp)
	case rejected >= r.quorum():
		r.becomeFollower(r.store.Term, None)
	}
}

// ------------------------------------------------------------- replication

func (r *Raft) send(m Message) {
	m.From = r.id
	if m.Term == 0 {
		m.Term = r.store.Term
	}
	r.msgs = append(r.msgs, m)
}

func (r *Raft) bcastAppend() {
	for _, p := range r.peers {
		if p != r.id {
			r.sendAppend(p)
		}
	}
}

func (r *Raft) sendAppend(to NodeID) {
	next := r.next[to]
	prev := next - 1
	prevTerm, ok := r.store.TermAt(prev)
	if !ok {
		// The entries this follower needs were compacted: ship the snapshot.
		snap := r.store.Snapshot()
		r.send(Message{To: to, Type: MsgSnap, Snapshot: &snap})
		r.next[to] = snap.Index + 1 // optimistic; a reject will rewind it
		return
	}
	last := r.store.LastIndex()
	hi := last + 1
	if hi-next > uint64(r.maxBatch) {
		hi = next + uint64(r.maxBatch)
	}
	var ents []Entry
	if next < hi {
		ents = r.store.Entries(next, hi)
	}
	r.send(Message{To: to, Type: MsgApp, Index: prev, LogTerm: prevTerm, Entries: ents, Commit: r.commit})
	// Pipelining: assume success and keep streaming. A rejection carries a
	// hint that rewinds next, so lost messages heal on the next heartbeat.
	r.next[to] = hi
}

func (r *Raft) handleAppend(m Message) {
	if r.state != StateFollower {
		r.becomeFollower(m.Term, m.From)
	}
	r.lead = m.From
	r.electionElapsed = 0

	if m.Index < r.commit {
		// Everything up to commit is already known good.
		r.send(Message{To: m.From, Type: MsgAppResp, Index: r.commit})
		return
	}
	if t, ok := r.store.TermAt(m.Index); !ok || t != m.LogTerm {
		r.send(Message{To: m.From, Type: MsgAppResp, Reject: true, RejectHint: r.rejectHint(m.Index)})
		return
	}

	// Skip entries we already have; truncate at the first conflict.
	ents := m.Entries
	for len(ents) > 0 {
		t, ok := r.store.TermAt(ents[0].Index)
		if !ok || t != ents[0].Term {
			break
		}
		ents = ents[1:]
	}
	if len(ents) > 0 {
		if ents[0].Index <= r.commit {
			panic("raft: leader tried to overwrite a committed entry")
		}
		r.store.Append(ents)
	}

	lastNew := m.Index + uint64(len(m.Entries))
	if c := min(m.Commit, lastNew); c > r.commit {
		r.commit = c
	}
	r.send(Message{To: m.From, Type: MsgAppResp, Index: lastNew})
}

// rejectHint tells the leader where to retry. If our log is too short, that
// is just past our end. If the terms conflict, it is the first index of the
// conflicting term, so the leader skips a whole term per round trip instead
// of one entry (the optimization from section 5.3 of the paper).
func (r *Raft) rejectHint(index uint64) uint64 {
	last := r.store.LastIndex()
	if index > last {
		return last + 1
	}
	t, _ := r.store.TermAt(index)
	i := index
	for i > r.commit+1 {
		pt, ok := r.store.TermAt(i - 1)
		if !ok || pt != t {
			break
		}
		i--
	}
	return i
}

func (r *Raft) handleSnapshot(m Message) {
	if r.state != StateFollower {
		r.becomeFollower(m.Term, m.From)
	}
	r.lead = m.From
	r.electionElapsed = 0
	snap := *m.Snapshot
	if snap.Index <= r.commit {
		r.send(Message{To: m.From, Type: MsgAppResp, Index: r.commit})
		return
	}
	r.store.InstallSnapshot(snap)
	r.commit = snap.Index
	r.applied = snap.Index
	r.pendingSnap = &snap
	r.send(Message{To: m.From, Type: MsgAppResp, Index: snap.Index})
}

func (r *Raft) handleAppendResponse(m Message) {
	if r.state != StateLeader {
		return
	}
	if m.Reject {
		// Rewind, but never below what we know matches, and always make
		// progress so we cannot loop forever.
		n := min(m.RejectHint, r.next[m.From]-1)
		if n <= r.match[m.From] {
			n = r.match[m.From] + 1
		}
		r.next[m.From] = max(n, 1)
		r.sendAppend(m.From)
		return
	}
	if m.Index > r.match[m.From] {
		r.match[m.From] = m.Index
		if r.next[m.From] <= m.Index {
			r.next[m.From] = m.Index + 1
		}
		if r.maybeCommit() {
			r.bcastAppend()
			return
		}
	}
	if r.next[m.From] <= r.store.LastIndex() {
		r.sendAppend(m.From)
	}
}

// maybeCommit advances commit to the highest index stored on a majority,
// but only if that entry is from the current term.
func (r *Raft) maybeCommit() bool {
	ms := make([]uint64, 0, len(r.peers))
	for _, p := range r.peers {
		ms = append(ms, r.match[p])
	}
	sort.Slice(ms, func(i, j int) bool { return ms[i] > ms[j] })
	n := ms[r.quorum()-1]
	if n <= r.commit {
		return false
	}
	if t, ok := r.store.TermAt(n); !ok || t != r.store.Term {
		return false
	}
	r.commit = n
	return true
}
