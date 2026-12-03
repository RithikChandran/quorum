// Package sim is a deterministic simulator for a quorum cluster.
//
// Everything that is normally non-deterministic (network delay, message loss,
// duplication and reordering, partitions, crashes and restarts, election
// timeouts, client timing) comes from one seeded RNG. So any failure found by
// the chaos tests is replayable bit for bit from its seed, which is the
// FoundationDB / TigerBeetle approach to testing distributed systems.
//
// While it runs, the simulator checks Raft's safety properties every tick:
//
//   - Election Safety: at most one leader per term.
//   - State Machine Safety: no two nodes ever apply different entries at the
//     same log index.
//
// At the end it checks that all replicas converged and that the full client
// history is linearizable.
package sim

import (
	"bytes"
	"container/heap"
	"fmt"
	"math/rand"
	"sort"

	"github.com/RithikChandran/quorum/kv"
	"github.com/RithikChandran/quorum/linearize"
	"github.com/RithikChandran/quorum/raft"
)

type Options struct {
	Seed    int64
	Nodes   int
	Clients int
	Keys    int

	ChaosTicks int // ticks of faults + traffic, then the cluster is healed

	DropRate     float64 // chance a message is lost
	DupRate      float64 // chance a message is delivered twice
	MaxDelay     int     // extra random delivery delay in ticks (reordering)
	PartitionP   float64 // per tick chance of a new random partition
	HealP        float64 // per tick chance the network heals
	CrashP       float64 // per tick chance a node crashes
	RestartP     float64 // per tick chance a crashed node restarts
	SnapshotEach int     // compact the log every N applied entries
	BounceP      float64 // per tick chance a node crashes and restarts at once
	MaxBatch     int     // max entries per AppendEntries (small = partial replication)

	ClientTimeout int // ticks before a client retries elsewhere
}

func DefaultOptions(seed int64) Options {
	return Options{
		Seed: seed, Nodes: 5, Clients: 4, Keys: 3,
		ChaosTicks: 3000,
		DropRate:   0.05, DupRate: 0.02, MaxDelay: 4,
		PartitionP: 0.004, HealP: 0.006, CrashP: 0.003, RestartP: 0.01,
		SnapshotEach:  64,
		ClientTimeout: 60,
	}
}

type Report struct {
	Ops            int
	Elections      int
	Crashes        int
	Partitions     int
	Snapshots      int
	MsgsSent       int
	MsgsDropped    int
	Ticks          int64
	MaxTerm        uint64
	Linearizable   bool
	CheckTimedOut  bool
	Violation      string
	FinalCommitIdx uint64
}

func (r Report) String() string {
	return fmt.Sprintf("ops=%d elections=%d crashes=%d partitions=%d snapshots=%d msgs=%d dropped=%d ticks=%d maxTerm=%d commit=%d linearizable=%v",
		r.Ops, r.Elections, r.Crashes, r.Partitions, r.Snapshots, r.MsgsSent, r.MsgsDropped, r.Ticks, r.MaxTerm, r.FinalCommitIdx, r.Linearizable)
}

// --------------------------------------------------------------- internals

type node struct {
	id    raft.NodeID
	store *raft.Storage // survives crashes, like a disk
	r     *raft.Raft    // nil while crashed
	kv    *kv.Store
	group int
}

type packet struct {
	at  int64
	seq int64
	m   raft.Message
}

type pq []*packet

func (q pq) Len() int { return len(q) }
func (q pq) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q pq) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *pq) Push(x any)   { *q = append(*q, x.(*packet)) }
func (q *pq) Pop() any     { o := *q; x := o[len(o)-1]; *q = o[:len(o)-1]; return x }

type client struct {
	id       uint64
	seq      uint64
	busy     bool
	cmd      kv.Command
	call     int64
	target   raft.NodeID
	deadline int64
	guess    raft.NodeID
}

type appliedRec struct {
	term uint64
	data []byte
}

type Cluster struct {
	opt     Options
	rng     *rand.Rand
	now     int64
	nodes   []*node
	net     pq
	pktSeq  int64
	clients []*client
	stopNew bool

	history   []linearize.Op
	leaders   map[uint64]raft.NodeID
	applied   map[uint64]appliedRec
	violation string
	rep       Report
}

func New(opt Options) *Cluster {
	c := &Cluster{
		opt:     opt,
		rng:     rand.New(rand.NewSource(opt.Seed)),
		leaders: map[uint64]raft.NodeID{},
		applied: map[uint64]appliedRec{},
	}
	for i := 1; i <= opt.Nodes; i++ {
		c.nodes = append(c.nodes, &node{id: raft.NodeID(i), store: raft.NewStorage()})
	}
	for _, n := range c.nodes {
		c.start(n) // after all nodes exist, so every node sees the full membership
	}
	for i := 1; i <= opt.Clients; i++ {
		c.clients = append(c.clients, &client{id: uint64(i)})
	}
	return c
}

func (c *Cluster) peers() []raft.NodeID {
	ids := make([]raft.NodeID, len(c.nodes))
	for i, n := range c.nodes {
		ids[i] = n.id
	}
	return ids
}

func (c *Cluster) start(n *node) {
	n.r = raft.New(raft.Config{
		ID: n.id, Peers: c.peers(), ElectionTick: 10, HeartbeatTick: 2,
		MaxEntriesPerMsg: c.opt.MaxBatch, Seed: c.rng.Int63(),
	}, n.store)
	n.kv = kv.New()
	if err := n.kv.Restore(n.store.Snapshot().Data); err != nil {
		panic(err)
	}
}

func (c *Cluster) fail(format string, args ...any) {
	if c.violation == "" {
		c.violation = fmt.Sprintf("t=%d: ", c.now) + fmt.Sprintf(format, args...)
	}
}

// ------------------------------------------------------------------ network

func (c *Cluster) send(m raft.Message) {
	c.rep.MsgsSent++
	if c.rng.Float64() < c.opt.DropRate {
		c.rep.MsgsDropped++
		return
	}
	copies := 1
	if c.rng.Float64() < c.opt.DupRate {
		copies = 2
	}
	for i := 0; i < copies; i++ {
		c.pktSeq++
		at := c.now + 1 + int64(c.rng.Intn(c.opt.MaxDelay+1))
		heap.Push(&c.net, &packet{at: at, seq: c.pktSeq, m: m})
	}
}

func (c *Cluster) deliver() {
	for c.net.Len() > 0 && c.net[0].at <= c.now {
		p := heap.Pop(&c.net).(*packet)
		from, to := c.nodes[p.m.From-1], c.nodes[p.m.To-1]
		if to.r == nil || from.group != to.group {
			c.rep.MsgsDropped++
			continue
		}
		to.r.Step(p.m)
		c.drain(to)
	}
}

// ------------------------------------------------------------ apply + check

func (c *Cluster) drain(n *node) {
	for {
		rd := n.r.Ready()
		if rd.Empty() {
			return
		}
		for _, m := range rd.Messages {
			c.send(m)
		}
		if rd.Snapshot != nil {
			if err := n.kv.Restore(rd.Snapshot.Data); err != nil {
				c.fail("node %d: bad snapshot: %v", n.id, err)
			}
		}
		for _, e := range rd.CommittedEntries {
			c.apply(n, e)
		}
		if n.r.Applied()-n.store.FirstIndex()+1 > uint64(c.opt.SnapshotEach) {
			n.r.Compact(n.r.Applied(), n.kv.Snapshot())
			c.rep.Snapshots++
		}
	}
}

func (c *Cluster) apply(n *node, e raft.Entry) {
	// State Machine Safety: the entry at each index is the same everywhere.
	if rec, ok := c.applied[e.Index]; ok {
		if rec.term != e.Term || !bytes.Equal(rec.data, e.Data) {
			c.fail("state machine safety: node %d applied (term %d) at index %d, another node applied term %d",
				n.id, e.Term, e.Index, rec.term)
		}
	} else {
		c.applied[e.Index] = appliedRec{e.Term, e.Data}
	}
	if e.Data == nil {
		return // leader no-op
	}
	cmd, err := kv.Decode(e.Data)
	if err != nil {
		c.fail("undecodable entry at %d", e.Index)
		return
	}
	res := n.kv.Apply(cmd)

	// A client only learns the result from the node it asked.
	cl := c.clients[cmd.ClientID-1]
	if cl.busy && cl.seq == cmd.Seq && cl.target == n.id {
		c.complete(cl, res)
	}
}

func (c *Cluster) checkLeaders() {
	for _, n := range c.nodes {
		if n.r == nil || !n.r.IsLeader() {
			continue
		}
		t := n.r.Term()
		if prev, ok := c.leaders[t]; ok && prev != n.id {
			c.fail("election safety: nodes %d and %d both leader in term %d", prev, n.id, t)
		} else if !ok {
			c.leaders[t] = n.id
			c.rep.Elections++
		}
		if t > c.rep.MaxTerm {
			c.rep.MaxTerm = t
		}
	}
}

// ------------------------------------------------------------------ clients

var kindMap = map[kv.OpKind]linearize.Kind{
	kv.OpGet: linearize.Get, kv.OpPut: linearize.Put, kv.OpAppend: linearize.Append, kv.OpCAS: linearize.CAS,
}

func (c *Cluster) complete(cl *client, res kv.Result) {
	cl.busy = false
	c.history = append(c.history, linearize.Op{
		Client: int(cl.id), Kind: kindMap[cl.cmd.Kind], Key: cl.cmd.Key,
		Input: cl.cmd.Value, Expect: cl.cmd.Expect, Output: res.Value, OK: res.OK,
		Call: cl.call, Return: c.now,
	})
}

func (c *Cluster) newOp(cl *client) {
	cl.seq++
	key := fmt.Sprintf("k%d", c.rng.Intn(c.opt.Keys))
	val := fmt.Sprintf("%d.%d", cl.id, cl.seq)
	cmd := kv.Command{ClientID: cl.id, Seq: cl.seq, Key: key}
	switch r := c.rng.Intn(10); {
	case r < 4:
		cmd.Kind = kv.OpGet
	case r < 7:
		cmd.Kind = kv.OpPut
		cmd.Value = val
	case r < 9:
		cmd.Kind = kv.OpAppend
		cmd.Value = "," + val
	default:
		cmd.Kind = kv.OpCAS
		cmd.Value = val
		// Expect a recent value so CAS sometimes succeeds.
		if len(c.history) > 0 {
			cmd.Expect = c.history[c.rng.Intn(len(c.history))].Output
		}
	}
	cl.cmd, cl.busy, cl.call = cmd, true, c.now
	cl.target = raft.None
	c.rep.Ops++
}

func (c *Cluster) driveClient(cl *client) {
	if !cl.busy {
		if c.stopNew || c.rng.Float64() > 0.3 {
			return
		}
		c.newOp(cl)
	}
	if cl.target != raft.None && c.now < cl.deadline {
		return // waiting
	}
	// (Re)submit, to the guessed leader or a random node.
	id := cl.guess
	if id == raft.None || c.rng.Float64() < 0.2 {
		id = raft.NodeID(1 + c.rng.Intn(len(c.nodes)))
	}
	n := c.nodes[id-1]
	cl.target = raft.None
	if n.r == nil {
		cl.guess = raft.None
		return
	}
	if _, _, ok := n.r.Propose(cl.cmd.Encode()); !ok {
		cl.guess = n.r.Leader() // like a "not leader, try X" redirect
		return
	}
	cl.guess, cl.target, cl.deadline = id, id, c.now+int64(c.opt.ClientTimeout)
	c.drain(n)
}

// ------------------------------------------------------------------- faults

func (c *Cluster) faults() {
	o := c.opt
	if c.rng.Float64() < o.PartitionP {
		for _, n := range c.nodes {
			n.group = c.rng.Intn(2)
		}
		c.rep.Partitions++
	}
	if c.rng.Float64() < o.HealP {
		for _, n := range c.nodes {
			n.group = 0
		}
	}
	down := 0
	for _, n := range c.nodes {
		if n.r == nil {
			down++
		}
	}
	if c.rng.Float64() < o.CrashP && down < (len(c.nodes)-1)/2 {
		n := c.nodes[c.rng.Intn(len(c.nodes))]
		if n.r != nil {
			n.r, n.kv = nil, nil // volatile state is gone; n.store survives
			c.rep.Crashes++
		}
	}
	if c.rng.Float64() < o.BounceP {
		// Fast process restart, most likely right after a node acted
		// (voted, appended): the moment a missing fsync would bite.
		n := c.nodes[c.rng.Intn(len(c.nodes))]
		if n.r != nil {
			c.start(n)
			c.rep.Crashes++
		}
	}
	if c.rng.Float64() < o.RestartP {
		n := c.nodes[c.rng.Intn(len(c.nodes))]
		if n.r == nil {
			c.start(n)
		}
	}
}

func (c *Cluster) heal() {
	for _, n := range c.nodes {
		n.group = 0
		if n.r == nil {
			c.start(n)
		}
	}
}

// -------------------------------------------------------------------- run

func (c *Cluster) tick() {
	c.now++
	c.deliver()
	for _, n := range c.nodes {
		if n.r != nil {
			n.r.Tick()
			c.drain(n)
		}
	}
	for _, cl := range c.clients {
		c.driveClient(cl)
	}
	c.checkLeaders()
}

func (c *Cluster) converged() bool {
	for _, cl := range c.clients {
		if cl.busy {
			return false
		}
	}
	var leader *node
	for _, n := range c.nodes {
		if n.r.IsLeader() {
			leader = n
		}
	}
	if leader == nil {
		return false
	}
	for _, n := range c.nodes {
		if n.r.Applied() != leader.r.Commit() || n.r.Commit() != leader.store.LastIndex() {
			return false
		}
	}
	for _, n := range c.nodes[1:] {
		if !n.kv.Equal(c.nodes[0].kv) {
			return false
		}
	}
	return true
}

// Run executes the scenario and returns a report. Report.Violation is empty
// if every check passed.
func (c *Cluster) Run() Report {
	for c.now < int64(c.opt.ChaosTicks) && c.violation == "" {
		c.faults()
		c.tick()
	}

	// Recovery phase: fix the network, restart everyone, stop new traffic
	// and require the cluster to finish all client ops and converge.
	c.heal()
	c.opt.DropRate, c.opt.DupRate = 0, 0
	c.stopNew = true
	deadline := c.now + 5000
	for !c.converged() && c.violation == "" {
		if c.now > deadline {
			c.fail("liveness: cluster did not converge after healing (%s)", c.debugState())
			break
		}
		c.tick()
	}

	c.rep.Ticks = c.now
	for _, n := range c.nodes {
		if n.r != nil && n.r.Commit() > c.rep.FinalCommitIdx {
			c.rep.FinalCommitIdx = n.r.Commit()
		}
	}
	if c.violation == "" {
		res := linearize.Check(c.history, 5_000_000)
		c.rep.Linearizable = res.OK
		c.rep.CheckTimedOut = res.TimedOut
		if !res.OK {
			c.fail("history not linearizable on key %q (%d ops)", res.BadKey, len(c.history))
		}
	}
	c.rep.Violation = c.violation
	return c.rep
}

func (c *Cluster) History() []linearize.Op { return c.history }

func (c *Cluster) debugState() string {
	var b bytes.Buffer
	ids := make([]int, 0)
	for i := range c.nodes {
		ids = append(ids, i)
	}
	sort.Ints(ids)
	for _, i := range ids {
		n := c.nodes[i]
		if n.r == nil {
			fmt.Fprintf(&b, "[n%d down] ", n.id)
			continue
		}
		fmt.Fprintf(&b, "[n%d %v term=%d commit=%d applied=%d last=%d] ", n.id, n.r.State(), n.r.Term(), n.r.Commit(), n.r.Applied(), n.store.LastIndex())
	}
	busy := 0
	for _, cl := range c.clients {
		if cl.busy {
			busy++
		}
	}
	fmt.Fprintf(&b, "busyClients=%d", busy)
	return b.String()
}
