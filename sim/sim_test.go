package sim

import (
	"os"
	"strconv"
	"testing"
)

// seeds returns how many chaos seeds to run. Default keeps `go test` fast;
// set QUORUM_SEEDS=2000 for a long soak.
func seeds(def int) int {
	if s := os.Getenv("QUORUM_SEEDS"); s != "" {
		if n, err := strconv.Atoi(s); err == nil {
			return n
		}
	}
	if testing.Short() {
		return def / 10
	}
	return def
}

func runSeeds(t *testing.T, n int, tweak func(*Options)) {
	t.Helper()
	var total Report
	for seed := int64(1); seed <= int64(n); seed++ {
		opt := DefaultOptions(seed)
		if tweak != nil {
			tweak(&opt)
		}
		rep := New(opt).Run()
		if rep.Violation != "" {
			t.Fatalf("seed %d: %s", seed, rep.Violation)
		}
		if rep.CheckTimedOut {
			t.Fatalf("seed %d: linearizability check ran out of budget", seed)
		}
		total.Ops += rep.Ops
		total.Elections += rep.Elections
		total.Crashes += rep.Crashes
		total.Partitions += rep.Partitions
		total.Snapshots += rep.Snapshots
		total.MsgsSent += rep.MsgsSent
		total.MsgsDropped += rep.MsgsDropped
	}
	t.Logf("%d seeds OK: %d client ops, %d elections, %d crashes, %d partitions, %d snapshots, %d msgs (%d dropped)",
		n, total.Ops, total.Elections, total.Crashes, total.Partitions, total.Snapshots, total.MsgsSent, total.MsgsDropped)
}

func TestChaosDefault(t *testing.T) {
	runSeeds(t, seeds(150), nil)
}

func TestChaosThreeNodes(t *testing.T) {
	runSeeds(t, seeds(100), func(o *Options) { o.Nodes = 3 })
}

func TestChaosVeryLossy(t *testing.T) {
	runSeeds(t, seeds(60), func(o *Options) {
		o.DropRate, o.DupRate, o.MaxDelay = 0.25, 0.1, 12
	})
}

func TestChaosConstantPartitions(t *testing.T) {
	runSeeds(t, seeds(60), func(o *Options) {
		o.PartitionP, o.HealP = 0.03, 0.02
	})
}

func TestChaosAggressiveCompaction(t *testing.T) {
	// Tiny snapshot interval forces InstallSnapshot to lagging followers.
	runSeeds(t, seeds(60), func(o *Options) { o.SnapshotEach = 4 })
}

func TestChaosOneKeyHighContention(t *testing.T) {
	runSeeds(t, seeds(60), func(o *Options) { o.Keys, o.Clients = 1, 6 })
}

func TestChaosLeaderChurn(t *testing.T) {
	// Constant leader changes with partially replicated logs: the setting
	// for the "Figure 8" bug, where a leader commits an old-term entry by
	// counting replicas and a later leader overwrites it.
	runSeeds(t, seeds(150), func(o *Options) {
		o.Nodes = 5
		o.CrashP, o.RestartP = 0.02, 0.05
		o.PartitionP, o.HealP = 0.02, 0.03
		o.DropRate, o.MaxDelay = 0.15, 8
		o.ChaosTicks = 4000
		o.MaxBatch = 1
		o.BounceP = 0.02
	})
}

func TestDeterministic(t *testing.T) {
	a := New(DefaultOptions(7)).Run()
	b := New(DefaultOptions(7)).Run()
	if a != b {
		t.Fatalf("same seed, different runs:\n%v\n%v", a, b)
	}
}
