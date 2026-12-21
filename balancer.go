package upstream

import (
	"fmt"
	"math/rand/v2"
	"sync/atomic"
)

// A Candidate is a balancer's view of one backend.
type Candidate struct {
	// InFlight counts the backend's requests in flight. Load-aware
	// balancers read it; nil means no load information, read as zero.
	InFlight *atomic.Int64

	// Latency is the backend's moving average latency in nanoseconds, as
	// reported with Lease.Observe; zero means no sample yet, and nil no
	// latency information. Latency-aware balancers read it at pick time.
	Latency *atomic.Int64

	// Meta is whatever the caller attaches to the candidate. A Pool sets
	// it to the *Backend[T], so that a balancer can route by the
	// backend's value, such as its zone or labels, or by its Status.
	Meta any

	// ID identifies the backend. Consistent hashing places backends by ID,
	// so equal IDs map keys to the same place in every process.
	ID string

	// Weight is the backend's relative capacity. Zero means one.
	Weight uint64
}

func (c *Candidate) weight() uint64 {
	return max(c.Weight, 1)
}

// A Balancer builds Pickers for sets of candidates. A Pool builds one
// Picker per cost band within a priority tier and calls Build when its
// candidates change: when members join, leave or change weight, go down or
// come back, are ejected or restored, and at the steps of a slow start; a
// tier whose candidates did not change keeps its Picker. Calls never overlap for one pool and never happen
// while the pool holds a lock; picks use the previous Picker until Build
// returns. If Build or Update panics, the pool recovers, keeps the
// previous Picker, reports an [EventBalancerPanic] and calls the Balancer
// again on its next change. A Balancer that can update a Picker more
// cheaply than it builds one also implements [Updater].
//
// Balancers can be used without a Pool: build a Picker from candidates and
// call Pick.
type Balancer interface {
	// Build returns a Picker for candidates, which is never empty. The
	// Picker may keep the slice; the caller does not modify it afterwards.
	Build(candidates []Candidate) Picker
}

// An Updater is a Balancer that derives a Picker from the previous one,
// for balancers whose Build does work per candidate that a change of a
// few candidates need not redo, such as hash rings. A Pool calls Update
// instead of Build when it has a Picker that the same Balancer made for
// the same tier, and passes the Delta between the two candidate lists when
// it knows it, so that a change costs time in proportion to what changed,
// plus copying. The result must be what Build would return for
// candidates.
type Updater interface {
	Balancer

	// Update returns a Picker for candidates, which is never empty. prev
	// was returned by Build or Update of this Balancer and may still be
	// in use by picks: Update must not modify it. d, if not nil, says how
	// candidates differ from prev's candidates: deleting those at
	// d.Removed and inserting candidates[i] for every i in d.Added gives
	// candidates, and the others are unchanged, weight included. A nil d
	// means the difference is not known.
	Update(prev Picker, candidates []Candidate, d *Delta) Picker
}

// A Delta is the difference between two candidate lists that keep their
// relative order: the old list without the candidates at Removed, with
// candidates inserted at Added, is the new list. A candidate whose weight
// changed is removed and added.
type Delta struct {
	// Removed holds indexes in the old list, ascending.
	Removed []int

	// Added holds indexes in the new list, ascending.
	Added []int
}

// Remap calls fn with the old and new index of every candidate the change
// kept, in order. It costs time linear in the new list.
func (d *Delta) Remap(newLen int, fn func(oldIndex, newIndex int)) {
	removed, added := d.Removed, d.Added
	o := 0
	for n := range newLen {
		if len(added) > 0 && added[0] == n {
			added = added[1:]
			continue
		}
		for len(removed) > 0 && removed[0] == o {
			removed = removed[1:]
			o++
		}
		fn(o, n)
		o++
	}
}

// splice returns old with the changes of d applied: the elements at
// d.Removed dropped and, at every index of d.Added, the element that add
// returns for it. It copies runs of unchanged elements.
func splice[E any](old []E, d *Delta, add func(newIndex int) E) []E {
	out := make([]E, 0, len(old)-len(d.Removed)+len(d.Added))
	removed, added := d.Removed, d.Added
	o := 0
	for len(removed) > 0 || len(added) > 0 {
		// The next old index to drop, or the old index at which the
		// next insertion falls.
		nextR := len(old)
		if len(removed) > 0 {
			nextR = removed[0]
		}
		if len(added) > 0 {
			// The insertion is at new index added[0]: copy old elements
			// until out reaches it, unless a removal comes first.
			need := added[0] - len(out)
			if o+need <= nextR {
				out = append(out, old[o:o+need]...)
				o += need
				out = append(out, add(added[0]))
				added = added[1:]
				continue
			}
		}
		out = append(out, old[o:nextR]...)
		o = nextR + 1
		removed = removed[1:]
	}
	return append(out, old[o:]...)
}

// A Picker chooses among the candidates it was built from. It must be safe
// for concurrent use and should not allocate.
type Picker interface {
	// Pick returns the index of the chosen candidate. key is the request's
	// hash for key-affine balancers, or a random number when the caller
	// has no key. attempt is 0 for the first choice; when the caller
	// cannot use the chosen backend it asks again with attempt 1, 2 and so
	// on, and a Picker that is deterministic for a key should then return
	// other candidates.
	Pick(key uint64, attempt int) int
}

// A Ranker is a Picker that can order all its candidates for a key at
// once, for Pickers whose Pick with a large attempt costs as much as
// ranking. A Pool can use Rank when its tier workspace is available, and
// Pick for successive attempts during overlapping rankings. Built-in hash
// pickers have specialized fallback paths.
type Ranker interface {
	Picker

	// Rank writes the index of every candidate to dst, which has one
	// element per candidate, in the order that Pick returns them for key
	// with attempts 0, 1, 2 and so on. The caller may reuse dst as soon as
	// Rank returns. Rank should need no memory beyond
	// dst for small candidate sets and a fixed number of allocations, not
	// growing with the calls, for large ones: the built-in Rendezvous
	// allocates nothing up to 64 candidates and one scratch buffer per
	// call beyond.
	Rank(key uint64, dst []int)
}

// RoundRobin returns a Balancer that cycles through the candidates in
// order and ignores weights. Each Picker starts at a random position so
// that many pools do not hit the same backend in step.
func RoundRobin() Balancer { return roundRobin{} }

type roundRobin struct{}

func (roundRobin) Build(c []Candidate) Picker { return newCounterPicker(len(c)) }

func (roundRobin) String() string { return "round-robin" }

type counterPicker struct {
	next atomic.Uint64
	n    uint64
}

func newCounterPicker(n int) *counterPicker {
	p := &counterPicker{n: u64(n)}
	p.next.Store(rand.Uint64N(p.n))
	return p
}

// Pick returns the next position of the cycle.
func (p *counterPicker) Pick(_ uint64, _ int) int {
	// Wrap at the period itself. Wrapping a free-running counter at 2^64
	// would skip positions unless the period divides 2^64.
	if p.n&(p.n-1) == 0 {
		return index(p.next.Add(1) & (p.n - 1))
	}
	for {
		i := p.next.Load()
		next := i + 1
		if next == p.n {
			next = 0
		}
		if p.next.CompareAndSwap(i, next) {
			return index(next)
		}
	}
}

// Random returns a Balancer that picks candidates at random in proportion
// to their weights, using the alias method so each pick takes constant
// time.
func Random() Balancer { return random{} }

type random struct{}

func (random) String() string { return "random" }

func (random) Build(c []Candidate) Picker {
	equal := true
	for i := range c {
		equal = equal && c[i].weight() == c[0].weight()
	}
	if equal {
		return uniformPicker{n: len(c)}
	}
	return newAliasPicker(c)
}

type uniformPicker struct{ n int }

func (p uniformPicker) Pick(_ uint64, _ int) int { return rand.IntN(p.n) }

// aliasPicker gives each column exactly total integer units of mass.
// Its owner's share is prob, the alias receives the rest.
type aliasPicker struct {
	prob    []wide
	alias   []int
	total   wide
	area    uint64 // all columns together, or zero if wider than one word
	weights []uint64
}

func newAliasPicker(c []Candidate) *aliasPicker {
	n := len(c)
	p := &aliasPicker{prob: make([]wide, n), alias: make([]int, n), total: weightSum(c), weights: make([]uint64, n)}
	if x := product(p.total.lo, u64(n)); p.total.hi == 0 && x.hi == 0 {
		p.area = x.lo
	}
	var small, large []int
	for i := range c {
		p.weights[i] = c[i].weight()
		p.prob[i] = product(p.weights[i], u64(n))
		if p.prob[i].less(p.total) {
			small = append(small, i)
		} else {
			large = append(large, i)
		}
	}
	for len(small) > 0 {
		s, l := small[len(small)-1], large[len(large)-1]
		small = small[:len(small)-1]
		p.alias[s] = l
		p.prob[l] = p.prob[l].sub(p.total.sub(p.prob[s]))
		if p.prob[l].less(p.total) {
			large = large[:len(large)-1]
			small = append(small, l)
		}
	}
	return p
}

func (p *aliasPicker) Pick(_ uint64, _ int) int {
	// One uniform draw supplies both a column and a position in it.
	if p.area != 0 {
		x := rand.Uint64N(p.area)
		n := u64(len(p.prob))
		i := index(x % n)
		if x/n < p.prob[i].lo {
			return i
		}
		return p.alias[i]
	}
	i := rand.IntN(len(p.prob))
	if p.total.below().less(p.prob[i]) {
		return i
	}
	return p.alias[i]
}

// loadPicker holds what the load-aware pickers read.
type loadPicker struct {
	loads   []*atomic.Int64
	weights []uint64
}

func newLoadPicker(c []Candidate) loadPicker {
	p := loadPicker{loads: make([]*atomic.Int64, len(c)), weights: make([]uint64, len(c))}
	for i := range c {
		p.loads[i] = c[i].InFlight
		p.weights[i] = c[i].weight()
	}
	return p
}

func (p *loadPicker) load(i int) uint64 {
	if l := p.loads[i]; l != nil {
		return uint64(max(l.Load(), 0))
	}
	return 0
}

// PowerOfTwo compares the projected loads after accepting this pick,
// so that the heavier of two idle candidates wins.
func (p *loadPicker) lighter(i, j int) bool {
	return product(p.load(i)+1, p.weights[j]).less(product(p.load(j)+1, p.weights[i]))
}

// PowerOfTwo returns a Balancer that samples two distinct candidates at
// random and picks the one with the lower projected load, the in-flight
// count plus one divided by weight. It approaches least-connections balancing at constant cost and
// avoids the herding that strict least-connections shows when many
// clients see the same idle backend.
func PowerOfTwo() Balancer { return powerOfTwo{} }

type powerOfTwo struct{}

func (powerOfTwo) String() string { return "power-of-two" }

func (powerOfTwo) Build(c []Candidate) Picker {
	return &p2cPicker{loadPicker: newLoadPicker(c)}
}

type p2cPicker struct{ loadPicker }

func (p *p2cPicker) Pick(_ uint64, _ int) int {
	n := len(p.weights)
	if n == 1 {
		return 0
	}
	i := rand.IntN(n)
	j := rand.IntN(n - 1)
	if j >= i {
		j++
	}
	if p.lighter(j, i) {
		return j
	}
	return i
}

// LeastConn returns a Balancer that picks the candidate with the fewest
// requests in flight relative to its weight, breaking ties at random. Each
// pick compares in-flight counts divided by weights, without rounding.
func LeastConn() Balancer { return leastConn{} }

type leastConn struct{}

func (leastConn) String() string { return "least-conn" }

func (leastConn) Build(c []Candidate) Picker {
	return &leastConnPicker{loadPicker: newLoadPicker(c)}
}

type leastConnPicker struct{ loadPicker }

func (p *leastConnPicker) Pick(_ uint64, _ int) int {
	return p.best(nil)
}

func (p *leastConnPicker) best(eligible func(int) bool) int {
	n := len(p.weights)
	start := rand.IntN(n)
	best := -1
	var load uint64
	for k := range n {
		i := start + k
		if i >= n {
			i -= n
		}
		if eligible != nil && !eligible(i) {
			continue
		}
		x := p.load(i)
		if best < 0 || product(x, p.weights[best]).less(product(load, p.weights[i])) {
			best, load = i, x
			if x == 0 {
				break
			}
		}
	}
	return best
}

// ParseBalancer returns the built-in Balancer with the given name, as its
// String method writes it: "round-robin", "weighted-round-robin",
// "random", "power-of-two", "least-conn", "consistent-hash" (with the
// default HashConfig) or "rendezvous" (with the zero key). It suits
// configuration files; build a ConsistentHash or Rendezvous with options in
// code.
func ParseBalancer(name string) (Balancer, error) {
	switch name {
	case "round-robin":
		return RoundRobin(), nil
	case "weighted-round-robin":
		return WeightedRoundRobin(), nil
	case "random":
		return Random(), nil
	case "power-of-two":
		return PowerOfTwo(), nil
	case "least-conn":
		return LeastConn(), nil
	case "consistent-hash":
		return ConsistentHash(HashConfig{}), nil
	case "rendezvous":
		return Rendezvous(RendezvousConfig{}), nil
	}
	return nil, fmt.Errorf("upstream: unknown balancer %q", name) //nolint:err113 // a parse error names the text it rejected
}
