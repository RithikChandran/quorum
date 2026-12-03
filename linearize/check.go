// Package linearize checks whether a concurrent history of key-value
// operations is linearizable: whether there is some order of the operations,
// consistent with real time, in which every read sees the latest write.
//
// It implements the Wing & Gong search with Lowe's memoization (the same
// approach as the Porcupine checker used for the MIT 6.824 labs). The search
// is exponential in the worst case, so histories are split per key first:
// linearizability is compositional, so each key can be checked alone.
package linearize

import (
	"fmt"
	"sort"
)

type Kind uint8

const (
	Get Kind = iota
	Put
	Append
	CAS
)

// Op is one completed client operation. Call and Return are timestamps from
// a single clock (logical ticks in the simulator).
type Op struct {
	Client int
	Kind   Kind
	Key    string
	Input  string // value for Put/Append/CAS
	Expect string // CAS only
	Output string // value returned
	OK     bool   // CAS outcome
	Call   int64
	Return int64
}

func (o Op) String() string {
	return fmt.Sprintf("c%d %v %q in=%q out=%q ok=%v [%d,%d]", o.Client, o.Kind, o.Key, o.Input, o.Output, o.OK, o.Call, o.Return)
}

func (k Kind) String() string { return [...]string{"get", "put", "append", "cas"}[k] }

// step applies op to a register with value state. It returns whether the op's
// observed output is consistent with that state, and the new state.
func step(state string, o Op) (bool, string) {
	switch o.Kind {
	case Get:
		return o.Output == state, state
	case Put:
		return true, o.Input
	case Append:
		next := state + o.Input
		return o.Output == next, next
	case CAS:
		if state == o.Expect {
			return o.OK, o.Input
		}
		return !o.OK && o.Output == state, state
	}
	return false, state
}

// Result reports the outcome per key.
type Result struct {
	OK       bool
	BadKey   string
	Checked  int
	TimedOut bool
}

// Check verifies the whole history. maxSteps bounds the search per key
// (0 = unbounded); if exceeded, the result is reported as TimedOut, never as
// a false violation.
func Check(history []Op, maxSteps int) Result {
	byKey := map[string][]Op{}
	for _, o := range history {
		byKey[o.Key] = append(byKey[o.Key], o)
	}
	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	res := Result{OK: true}
	for _, k := range keys {
		ok, timedOut := checkKey(byKey[k], maxSteps)
		res.Checked += len(byKey[k])
		if timedOut {
			res.TimedOut = true
			continue
		}
		if !ok {
			return Result{OK: false, BadKey: k, Checked: res.Checked}
		}
	}
	return res
}

type entry struct {
	isCall     bool
	id         int
	op         *Op
	match      *entry // call -> its return entry
	prev, next *entry
}

type bitset []uint64

func newBitset(n int) bitset { return make(bitset, (n+63)/64) }
func (b bitset) set(i int)   { b[i/64] |= 1 << (i % 64) }
func (b bitset) clear(i int) { b[i/64] &^= 1 << (i % 64) }
func (b bitset) clone() bitset {
	c := make(bitset, len(b))
	copy(c, b)
	return c
}
func (b bitset) equal(o bitset) bool {
	for i := range b {
		if b[i] != o[i] {
			return false
		}
	}
	return true
}
func (b bitset) hash() uint64 {
	h := uint64(14695981039346656037)
	for _, w := range b {
		h ^= w
		h *= 1099511628211
	}
	return h
}

type cacheEntry struct {
	lin   bitset
	state string
}

func checkKey(ops []Op, maxSteps int) (ok bool, timedOut bool) {
	n := len(ops)
	if n == 0 {
		return true, false
	}

	// Build the event list. At equal timestamps calls sort before returns,
	// which treats the two ops as concurrent: the checker never reports a
	// violation because of a tie.
	type ev struct {
		t      int64
		isCall bool
		id     int
	}
	evs := make([]ev, 0, 2*n)
	for i := range ops {
		evs = append(evs, ev{ops[i].Call, true, i}, ev{ops[i].Return, false, i})
	}
	sort.Slice(evs, func(i, j int) bool {
		if evs[i].t != evs[j].t {
			return evs[i].t < evs[j].t
		}
		return evs[i].isCall && !evs[j].isCall
	})

	head := &entry{}
	calls := make([]*entry, n)
	rets := make([]*entry, n)
	prev := head
	for _, e := range evs {
		x := &entry{isCall: e.isCall, id: e.id, op: &ops[e.id], prev: prev}
		prev.next = x
		prev = x
		if e.isCall {
			calls[e.id] = x
		} else {
			rets[e.id] = x
		}
	}
	for i := 0; i < n; i++ {
		calls[i].match = rets[i]
	}

	lift := func(e *entry) {
		e.prev.next = e.next
		if e.next != nil {
			e.next.prev = e.prev
		}
		m := e.match
		m.prev.next = m.next
		if m.next != nil {
			m.next.prev = m.prev
		}
	}
	unlift := func(e *entry) {
		m := e.match
		m.prev.next = m
		if m.next != nil {
			m.next.prev = m
		}
		e.prev.next = e
		if e.next != nil {
			e.next.prev = e
		}
	}

	type frame struct {
		e     *entry
		state string
	}
	var stack []frame
	cache := map[uint64][]cacheEntry{}
	lin := newBitset(n)
	state := ""
	cur := head.next
	steps := 0

	for head.next != nil {
		steps++
		if maxSteps > 0 && steps > maxSteps {
			return false, true
		}
		if cur.isCall {
			okStep, next := step(state, *cur.op)
			if okStep {
				nl := lin.clone()
				nl.set(cur.id)
				h := nl.hash()
				seen := false
				for _, c := range cache[h] {
					if c.state == next && c.lin.equal(nl) {
						seen = true
						break
					}
				}
				if !seen {
					cache[h] = append(cache[h], cacheEntry{nl, next})
					stack = append(stack, frame{cur, state})
					state = next
					lin = nl
					lift(cur)
					cur = head.next
					continue
				}
			}
			cur = cur.next
		} else {
			// Hit a return whose op was not linearized yet: backtrack.
			if len(stack) == 0 {
				return false, false
			}
			top := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			state = top.state
			lin = lin.clone()
			lin.clear(top.e.id)
			unlift(top.e)
			cur = top.e.next
		}
	}
	return true, false
}
