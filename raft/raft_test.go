package raft

import (
	"fmt"
	"testing"
)

// net is a tiny synchronous network for unit tests: every message is
// delivered immediately unless the link is cut.
type net struct {
	nodes map[NodeID]*Raft
	cut   map[[2]NodeID]bool
}

func newNet(n int) *net {
	ids := make([]NodeID, n)
	for i := range ids {
		ids[i] = NodeID(i + 1)
	}
	nw := &net{nodes: map[NodeID]*Raft{}, cut: map[[2]NodeID]bool{}}
	for _, id := range ids {
		nw.nodes[id] = New(Config{ID: id, Peers: ids, ElectionTick: 10, Seed: 1}, NewStorage())
	}
	return nw
}

func (nw *net) isolate(id NodeID) {
	for o := range nw.nodes {
		if o != id {
			nw.cut[[2]NodeID{id, o}] = true
			nw.cut[[2]NodeID{o, id}] = true
		}
	}
}

func (nw *net) heal() { nw.cut = map[[2]NodeID]bool{} }

// flush delivers until no messages remain. Committed entries are drained.
func (nw *net) flush() {
	for again := true; again; {
		again = false
		for _, r := range nw.nodes {
			rd := r.Ready()
			for _, m := range rd.Messages {
				if nw.cut[[2]NodeID{m.From, m.To}] {
					continue
				}
				nw.nodes[m.To].Step(m)
				again = true
			}
		}
	}
}

func (nw *net) tick(n int) {
	for i := 0; i < n; i++ {
		for _, r := range nw.nodes {
			r.Tick()
		}
		nw.flush()
	}
}

func (nw *net) leader() *Raft {
	var l *Raft
	for _, r := range nw.nodes {
		if r.IsLeader() {
			if l != nil && l.Term() == r.Term() {
				panic("two leaders in one term")
			}
			if l == nil || r.Term() > l.Term() {
				l = r
			}
		}
	}
	return l
}

func TestElectsExactlyOneLeader(t *testing.T) {
	nw := newNet(5)
	nw.tick(40)
	l := nw.leader()
	if l == nil {
		t.Fatal("no leader elected")
	}
	for _, r := range nw.nodes {
		if r.Leader() != l.ID() {
			t.Fatalf("node %d thinks leader is %d, want %d", r.ID(), r.Leader(), l.ID())
		}
	}
}

func TestReplicatesAndCommits(t *testing.T) {
	nw := newNet(3)
	nw.tick(40)
	l := nw.leader()
	for i := 0; i < 10; i++ {
		if _, _, ok := l.Propose([]byte(fmt.Sprintf("cmd%d", i))); !ok {
			t.Fatal("propose failed on leader")
		}
	}
	nw.tick(5)
	for _, r := range nw.nodes {
		if r.Commit() != l.Storage().LastIndex() {
			t.Fatalf("node %d commit=%d want %d", r.ID(), r.Commit(), l.Storage().LastIndex())
		}
	}
}

func TestFollowerRejectsProposals(t *testing.T) {
	nw := newNet(3)
	nw.tick(40)
	for _, r := range nw.nodes {
		if !r.IsLeader() {
			if _, _, ok := r.Propose([]byte("x")); ok {
				t.Fatal("follower accepted a proposal")
			}
		}
	}
}

func TestLeaderFailover(t *testing.T) {
	nw := newNet(5)
	nw.tick(40)
	old := nw.leader()
	old.Propose([]byte("before"))
	nw.tick(3)
	nw.isolate(old.ID())
	nw.tick(60)
	nl := nw.leader()
	if nl == nil || nl.ID() == old.ID() || nl.Term() <= old.Term() {
		t.Fatalf("no new leader after isolating %d", old.ID())
	}
	// Old leader still believes it leads its stale term, but cannot commit.
	idx, _, ok := old.Propose([]byte("lost write"))
	nw.tick(5)
	if ok && old.Commit() >= idx {
		t.Fatal("isolated leader committed a write")
	}
	nw.heal()
	nw.tick(10)
	if old.IsLeader() || old.Term() != nl.Term() {
		t.Fatal("old leader did not step down after healing")
	}
	if old.Commit() != nl.Commit() {
		t.Fatalf("old leader did not catch up: %d vs %d", old.Commit(), nl.Commit())
	}
}

func TestPreVoteStopsDisruptiveRejoin(t *testing.T) {
	// A node cut off from the cluster keeps timing out. Without pre-vote it
	// would bump its term every timeout, and when it came back it would force
	// the healthy leader to step down. With pre-vote its term stays put.
	nw := newNet(3)
	nw.tick(40)
	l := nw.leader()
	var lonely *Raft
	for _, r := range nw.nodes {
		if r != l {
			lonely = r
			break
		}
	}
	termBefore := lonely.Term()
	nw.isolate(lonely.ID())
	nw.tick(200)
	if lonely.Term() != termBefore {
		t.Fatalf("isolated node bumped term %d -> %d", termBefore, lonely.Term())
	}
	nw.heal()
	nw.tick(5)
	if !l.IsLeader() || l.Term() != termBefore {
		t.Fatal("healthy leader was disrupted by a rejoining node")
	}
}

func TestStorageCompactAndInstall(t *testing.T) {
	s := NewStorage()
	for i := uint64(1); i <= 10; i++ {
		s.Append([]Entry{{Index: i, Term: 1 + i/5}})
	}
	s.Compact(6, []byte("snap"))
	if s.FirstIndex() != 7 || s.LastIndex() != 10 {
		t.Fatalf("after compact: first=%d last=%d", s.FirstIndex(), s.LastIndex())
	}
	if _, ok := s.TermAt(5); ok {
		t.Fatal("compacted entry still visible")
	}
	if term, ok := s.TermAt(6); !ok || term != 2 {
		t.Fatal("snapshot boundary term lost")
	}
	// Snapshot that matches our log keeps the suffix.
	s.InstallSnapshot(Snapshot{Index: 8, Term: 2})
	if s.FirstIndex() != 9 || s.LastIndex() != 10 {
		t.Fatalf("matching snapshot dropped the suffix: first=%d last=%d", s.FirstIndex(), s.LastIndex())
	}
	// Snapshot from a different history wipes the log.
	s.InstallSnapshot(Snapshot{Index: 20, Term: 9})
	if s.LastIndex() != 20 || s.LastTerm() != 9 {
		t.Fatal("conflicting snapshot did not replace the log")
	}
}
