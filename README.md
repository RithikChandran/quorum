# quorum

A fault-tolerant, **linearizable key-value store** built on a from-scratch implementation of the **Raft consensus algorithm** in Go, with no Raft library. It is tested by a **deterministic simulator** that injects crashes, network partitions, and message loss, duplication and reordering, then proves every run is correct.

- **Raft** with leader election, log replication, **pre-vote**, fast log backtracking, pipelined replication, and **log compaction with InstallSnapshot**
- **Exactly-once client semantics** through client sessions, so a retried write is never applied twice
- **Deterministic simulation testing**: every source of randomness comes from one seed, so any failure replays bit for bit
- **Linearizability checker** (Wing & Gong search with memoization, the same algorithm as Porcupine) that verifies every client history the simulator produces
- **Runs as a real cluster**: TCP transport, HTTP API, crash-safe persistence with fsync and atomic rename

```
$ go test ./sim -v
150 seeds OK: 150430 client ops, 620 elections, 883 crashes, 1773 partitions, 8609 snapshots, 4204734 msgs (874641 dropped)
...
```

Every `go test` run puts **522,000+ client operations** through **640 randomized clusters**, with **19,000+ crashes, 22,000+ partitions and 14.7M messages** (about 20% dropped). It checks Raft's safety properties on every tick and checks linearizability on every history.

## Architecture

```mermaid
flowchart TB
    subgraph node[one quorum node]
        HTTP[HTTP API<br/>GET / PUT / append / CAS] -->|proposal| LOOP
        LOOP[node loop<br/>single goroutine] -->|Tick / Step / Propose| RAFT[raft.Raft<br/>pure state machine]
        RAFT -->|Ready: msgs, committed entries, snapshot| LOOP
        LOOP -->|1. fsync| DISK[(state file)]
        LOOP -->|2. send| TCP[transport.TCP]
        LOOP -->|3. apply| KV[kv.Store<br/>+ client sessions]
    end
    TCP <-->|gob over TCP| PEERS[other nodes]
```

The Raft core (`raft/`) has **no goroutines, no clock and no I/O**. Time only moves when the caller calls `Tick()`, and messages only arrive through `Step()`. Everything the node wants to do comes back out of `Ready()`. etcd's Raft uses the same design. It means the same code runs in two places:

- in production, driven by a real ticker, TCP and an fsync'd disk (`server/`)
- in tests, driven by a simulated clock, network and disk that a seed controls completely (`sim/`)

## How the testing works

Distributed systems bugs hide in rare interleavings: a node crashes right after voting, or a message arrives after the leader that sent it has been replaced. Unit tests don't find these. So `sim/` runs whole clusters under a hostile "nemesis":

| Fault | How |
|---|---|
| Message loss, duplication, reordering | every message is dropped, duplicated, or delayed by a random number of ticks |
| Network partitions | nodes are split into random groups that can't talk |
| Crashes | a node loses all volatile state; its durable `Storage` survives like a disk |
| Bounces | crash and restart in the same instant, the moment a missing fsync would bite |
| Partial replication | tiny AppendEntries batches so logs end up half copied when leaders change |

While it runs, the simulator asserts on **every tick**:

- **Election Safety**: at most one leader per term
- **State Machine Safety**: no two nodes ever apply different entries at the same index

After healing the network it requires **liveness** (every client op finishes and all replicas converge to identical state), then runs the **linearizability checker** over the full client history (gets, puts, appends and compare-and-swaps from concurrent clients, with retries).

### Does it actually catch bugs?

A test suite that never fails proves nothing. So I planted real Raft bugs one at a time and checked that the simulator finds each one:

| Planted bug | Caught by | Result |
|---|---|---|
| Votes granted without the "candidate log is up to date" check | chaos (default) | state machine safety violation |
| Client sessions disabled (retries applied twice) | chaos (default) | history not linearizable |
| Leader counts replicas for **old-term entries** (the paper's Figure 8 bug) | leader-churn, 1000 seeds | state machine safety violation at seed 779 |
| Follower trusts `leaderCommit` past the entries it verified | leader-churn | state machine safety violation |
| Vote not persisted across a restart | leader-churn | **two leaders in term 26** |

The last three only showed up after I added the bounce and partial-replication faults. Before that, the same 1000+ seeds passed with the bugs in place. The test harness needed work, not just the code.

Run a long soak:

```bash
QUORUM_SEEDS=2000 go test ./sim -v
```

## Run a real cluster

```bash
bash scripts/demo.sh
```

It starts 3 nodes, writes through a follower (which redirects to the leader), `kill -9`s the leader, shows a new leader serving the same data and taking new writes, then restarts the dead node from disk and shows it catch up:

```
== killing the leader (node 1)
new leader is node 3
{"key":"apple","ok":true,"served_by":3,"value":"apple-v2"}
{"key":"log","ok":true,"served_by":3,"value":"a,b,"}
{"key":"durian","ok":true,"served_by":3,"value":"written-while-node-1-was-dead"}

== restarting node 1 from its data on disk
node 1 caught up:
{"id":1,"state":"follower","term":2,"leader":3,"commit":13,"applied":13,...}
```

Or by hand:

```bash
go build -o bin/quorum ./cmd/quorum
C=1=127.0.0.1:7001/127.0.0.1:8001,2=127.0.0.1:7002/127.0.0.1:8002,3=127.0.0.1:7003/127.0.0.1:8003
bin/quorum -id 1 -cluster $C &  bin/quorum -id 2 -cluster $C &  bin/quorum -id 3 -cluster $C &

curl -L -X PUT localhost:8001/kv/name -d alice
curl -L localhost:8002/kv/name
curl -L -X POST "localhost:8001/kv/name?op=cas&expect=alice" -d bob
curl localhost:8001/status
```

For exactly-once retries, send `X-Client-Id` and `X-Seq` headers. A retry with the same pair returns the original result instead of applying again.

## Design notes

- **Pre-vote** (Raft thesis 9.6): before bumping its term, a candidate asks whether it *could* win. A node that was partitioned away therefore can't rejoin and force a healthy leader to step down. `TestPreVoteStopsDisruptiveRejoin` covers this.
- **No-op on election**: a new leader appends an empty entry from its own term right away. A leader may only commit entries from its current term by counting replicas (Figure 8), so this is how earlier entries commit promptly.
- **Fast backtracking**: on a log mismatch the follower returns the first index of the conflicting term, so the leader skips a whole term per round trip instead of one entry.
- **Pipelining**: the leader advances `next` optimistically and keeps streaming. A lost message heals on the next heartbeat, when the follower's rejection rewinds `next`.
- **Reads go through the log** so they are linearizable even right after a leader change. ReadIndex or leases would be faster; see below.
- **Persistence order**: the node loop fsyncs term, vote and log **before** sending any message that depends on them, using write-temp, fsync, rename, then fsync the directory. A crash at any point leaves the old state or the new one, never a mix.

## Layout

```
raft/        consensus core: election, replication, pre-vote, snapshots   (pure, no I/O)
kv/          replicated state machine + client sessions
sim/         deterministic cluster simulator and chaos tests
linearize/   linearizability checker
transport/   TCP transport
server/      node loop, HTTP API, durable state
cmd/quorum/  binary
```

## What I'd build next

- ReadIndex reads (no log write per read) and leader leases
- Segmented write-ahead log instead of rewriting the state file
- Membership changes (joint consensus)
- Multi-Raft: shard keys across many Raft groups

## License

MIT
