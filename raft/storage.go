package raft

// Storage is the durable part of a Raft node: current term, vote, log and the
// latest snapshot. In the simulator a Storage outlives a crashed node, which
// is exactly the guarantee a disk gives a real one. Volatile state (commit
// index, who the leader is) lives in Raft and is lost on a crash.
//
// The log is kept as a slice whose element 0 is a sentinel holding the index
// and term of the last entry covered by the snapshot.
type Storage struct {
	Term uint64
	Vote NodeID

	ents []Entry  // ents[0] is the sentinel
	snap Snapshot // latest snapshot (empty at start)

	// Dirty is set whenever durable state changes, so a disk-backed caller
	// knows it must flush before sending messages.
	Dirty bool
}

func NewStorage() *Storage {
	return &Storage{ents: []Entry{{}}}
}

func (s *Storage) offset() uint64 { return s.ents[0].Index }

// FirstIndex is the first index still in the log (not compacted).
func (s *Storage) FirstIndex() uint64 { return s.offset() + 1 }

func (s *Storage) LastIndex() uint64 { return s.offset() + uint64(len(s.ents)) - 1 }

func (s *Storage) LastTerm() uint64 { return s.ents[len(s.ents)-1].Term }

// Term returns the term of entry i. ok is false if i was compacted away or
// is past the end of the log. The snapshot boundary itself is known.
func (s *Storage) TermAt(i uint64) (term uint64, ok bool) {
	off := s.offset()
	if i < off || i > s.LastIndex() {
		return 0, false
	}
	return s.ents[i-off].Term, true
}

// Entries returns a copy of [lo, hi). Both must be inside the log.
func (s *Storage) Entries(lo, hi uint64) []Entry {
	off := s.offset()
	if lo <= off || hi > s.LastIndex()+1 {
		panic("raft: entries out of range")
	}
	out := make([]Entry, hi-lo)
	copy(out, s.ents[lo-off:hi-off])
	return out
}

func (s *Storage) Snapshot() Snapshot { return s.snap }

func (s *Storage) SetHardState(term uint64, vote NodeID) {
	if s.Term != term || s.Vote != vote {
		s.Term, s.Vote = term, vote
		s.Dirty = true
	}
}

// Append adds entries that directly follow index ents[0].Index-1. Anything in
// the log from that point on is replaced (Raft only calls this after it has
// found the first conflicting entry).
func (s *Storage) Append(ents []Entry) {
	if len(ents) == 0 {
		return
	}
	first := ents[0].Index
	off := s.offset()
	if first <= off || first > s.LastIndex()+1 {
		panic("raft: append leaves a gap or rewrites the snapshot")
	}
	s.ents = append(s.ents[:first-off], ents...)
	s.Dirty = true
}

// Compact takes a snapshot of the state machine at index i (which must be
// applied) and drops all log entries up to and including i.
func (s *Storage) Compact(i uint64, data []byte) {
	off := s.offset()
	if i <= off {
		return
	}
	if i > s.LastIndex() {
		panic("raft: compact past end of log")
	}
	term := s.ents[i-off].Term
	rest := make([]Entry, 0, len(s.ents)-int(i-off))
	rest = append(rest, Entry{Index: i, Term: term})
	rest = append(rest, s.ents[i-off+1:]...)
	s.ents = rest
	s.snap = Snapshot{Index: i, Term: term, Data: data}
	s.Dirty = true
}

// InstallSnapshot replaces the log with a snapshot from the leader. If the
// log already contains the snapshot's last entry, the suffix after it is
// kept (it may still be valid). Otherwise the whole log is thrown away.
func (s *Storage) InstallSnapshot(snap Snapshot) {
	if t, ok := s.TermAt(snap.Index); ok && t == snap.Term && snap.Index <= s.LastIndex() {
		off := s.offset()
		rest := []Entry{{Index: snap.Index, Term: snap.Term}}
		rest = append(rest, s.ents[snap.Index-off+1:]...)
		s.ents = rest
	} else {
		s.ents = []Entry{{Index: snap.Index, Term: snap.Term}}
	}
	s.snap = snap
	s.Dirty = true
}

// Clone makes a deep copy (used by the file backed store to serialize).
func (s *Storage) Clone() *Storage {
	c := &Storage{Term: s.Term, Vote: s.Vote, snap: s.snap}
	c.ents = append([]Entry(nil), s.ents...)
	return c
}

// Export / Import are used for persistence.
type StorageImage struct {
	Term     uint64
	Vote     NodeID
	Entries  []Entry
	Snapshot Snapshot
}

func (s *Storage) Export() StorageImage {
	return StorageImage{Term: s.Term, Vote: s.Vote, Entries: append([]Entry(nil), s.ents...), Snapshot: s.snap}
}

func ImportStorage(img StorageImage) *Storage {
	if len(img.Entries) == 0 {
		img.Entries = []Entry{{}}
	}
	return &Storage{Term: img.Term, Vote: img.Vote, ents: img.Entries, snap: img.Snapshot}
}
