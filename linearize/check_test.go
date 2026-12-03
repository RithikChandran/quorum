package linearize

import "testing"

func TestSequentialHistory(t *testing.T) {
	h := []Op{
		{Kind: Put, Key: "x", Input: "1", Output: "1", Call: 0, Return: 1},
		{Kind: Get, Key: "x", Output: "1", Call: 2, Return: 3},
		{Kind: Append, Key: "x", Input: "2", Output: "12", Call: 4, Return: 5},
		{Kind: Get, Key: "x", Output: "12", Call: 6, Return: 7},
	}
	if r := Check(h, 0); !r.OK {
		t.Fatal("expected linearizable")
	}
}

func TestConcurrentWritesEitherOrder(t *testing.T) {
	// Two overlapping puts: a later read may see either, but two reads
	// after both finished must agree.
	h := []Op{
		{Client: 1, Kind: Put, Key: "x", Input: "a", Output: "a", Call: 0, Return: 10},
		{Client: 2, Kind: Put, Key: "x", Input: "b", Output: "b", Call: 1, Return: 9},
		{Client: 3, Kind: Get, Key: "x", Output: "a", Call: 11, Return: 12},
	}
	if r := Check(h, 0); !r.OK {
		t.Fatal("expected linearizable (b then a)")
	}
	h = append(h, Op{Client: 3, Kind: Get, Key: "x", Output: "b", Call: 13, Return: 14})
	if r := Check(h, 0); r.OK {
		t.Fatal("reads flip-flopped after writes finished; should not be linearizable")
	}
}

func TestStaleRead(t *testing.T) {
	// A read that starts after a write finished must see it.
	h := []Op{
		{Kind: Put, Key: "x", Input: "1", Output: "1", Call: 0, Return: 1},
		{Kind: Put, Key: "x", Input: "2", Output: "2", Call: 2, Return: 3},
		{Kind: Get, Key: "x", Output: "1", Call: 4, Return: 5},
	}
	if r := Check(h, 0); r.OK {
		t.Fatal("stale read accepted")
	}
}

func TestReadDuringWriteMaySeeEither(t *testing.T) {
	for _, out := range []string{"", "1"} {
		h := []Op{
			{Kind: Put, Key: "x", Input: "1", Output: "1", Call: 0, Return: 10},
			{Kind: Get, Key: "x", Output: out, Call: 2, Return: 3},
		}
		if r := Check(h, 0); !r.OK {
			t.Fatalf("concurrent read of %q should be fine", out)
		}
	}
}

func TestCAS(t *testing.T) {
	h := []Op{
		{Kind: Put, Key: "x", Input: "1", Output: "1", Call: 0, Return: 1},
		{Client: 1, Kind: CAS, Key: "x", Expect: "1", Input: "2", Output: "2", OK: true, Call: 2, Return: 5},
		{Client: 2, Kind: CAS, Key: "x", Expect: "1", Input: "3", Output: "2", OK: false, Call: 3, Return: 6},
	}
	if r := Check(h, 0); !r.OK {
		t.Fatal("one CAS wins, the other sees its result")
	}
	h[2].OK, h[2].Output = true, "3"
	if r := Check(h, 0); r.OK {
		t.Fatal("two CAS from the same expected value cannot both win")
	}
}

func TestKeysAreIndependent(t *testing.T) {
	h := []Op{
		{Kind: Put, Key: "x", Input: "1", Output: "1", Call: 0, Return: 1},
		{Kind: Get, Key: "y", Output: "", Call: 2, Return: 3},
		{Kind: Get, Key: "x", Output: "", Call: 4, Return: 5}, // bad
	}
	r := Check(h, 0)
	if r.OK || r.BadKey != "x" {
		t.Fatalf("want violation on x, got %+v", r)
	}
}
