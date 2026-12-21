package upstream

import "sync"

// WeightedRoundRobin implements smooth weighted round-robin. Each step
// credits all weights, chooses the highest credit (first on ties) and
// charges it the total. For weights 5, 1, 1 a cycle is "aabacaa".
//
// Equal weights use a counter. Short cycles use a precomputed sequence.
// Longer cycles serialize credit updates within one Picker, using space
// linear in the candidates and time linear in the distinct weights.
func WeightedRoundRobin() Balancer { return weightedRoundRobin{} }

type weightedRoundRobin struct{}

func (weightedRoundRobin) String() string { return "weighted-round-robin" }

const maxSmoothWork = 1 << 22

func (weightedRoundRobin) Build(c []Candidate) Picker {
	g := c[0].weight()
	equal := true
	for i := range c {
		w := c[i].weight()
		equal = equal && w == c[0].weight()
		if g > 1 {
			g = gcd(g, w)
		}
	}
	if equal {
		return newCounterPicker(len(c))
	}
	w := make([]uint64, len(c))
	var cycle wide
	for i := range c {
		w[i] = c[i].weight() / g
		cycle = cycle.plus(w[i])
	}
	if cycle.hi == 0 && cycle.lo <= maxSmoothWork/u64(len(c)) {
		seq := make([]int32, cycle.lo)
		cur := make([]int64, len(c))
		for k := range seq {
			best := 0
			for i, x := range w {
				cur[i] += int64(index(x))
				if cur[i] > cur[best] {
					best = i
				}
			}
			cur[best] -= int64(index(cycle.lo))
			seq[k] = i32(best)
		}
		return &sequencePicker{counterPicker: newCounterPicker(len(seq)), seq: seq, restricted: newRestricted(w)}
	}
	return newSmoothPicker(w, cycle)
}

func gcd(a, b uint64) uint64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

type sequencePicker struct {
	*counterPicker
	seq        []int32
	restricted *restrictedSmooth
}

func (p *sequencePicker) Pick(_ uint64, _ int) int { return int(p.seq[p.counterPicker.Pick(0, 0)]) }

// Equal-weight members receive the same increments. They win in index
// order, and only the last win of a round lowers their maximum credit.
// Track that maximum and the next index instead of updating every member.
type smoothGroup struct {
	ids    []int
	credit wide
	weight uint64
	next   int
}

type smoothPicker struct {
	groups     []smoothGroup
	restricted *restrictedSmooth
	total      wide
	mu         sync.Mutex
}

func newSmoothPicker(weights []uint64, total wide) *smoothPicker {
	p := &smoothPicker{total: total, restricted: newRestricted(weights)}
	byWeight := make(map[uint64]int)
	for i, w := range weights {
		j, ok := byWeight[w]
		if !ok {
			j = len(p.groups)
			byWeight[w] = j
			p.groups = append(p.groups, smoothGroup{weight: w, credit: total})
		}
		p.groups[j].ids = append(p.groups[j].ids, i)
	}
	return p
}

// Pick returns the next group member by smooth weighted selection.
func (p *smoothPicker) Pick(_ uint64, _ int) int {
	// Credits are biased by the total S. The winning credit before charging
	// is positive, hence the biased minimum stays nonnegative. For the top
	// k unbiased credits their mean never exceeds S*(H_n-H_k), where H is
	// the harmonic sum: if the winner remains in the top k their sum cannot
	// grow. Otherwise their mean is bounded by the previous top k+1 mean
	// plus S/(k+1). With n Candidates fitting in a slice (n < 2^58),
	// even (2+H_n)*S fits in 128 bits.
	p.mu.Lock()
	best := &p.groups[0]
	for i := range p.groups {
		g := &p.groups[i]
		g.credit = g.credit.plus(g.weight)
		if best.credit.less(g.credit) || best.credit == g.credit && g.ids[g.next] < best.ids[best.next] {
			best = g
		}
	}
	id := best.ids[best.next]
	best.next++
	if best.next == len(best.ids) {
		best.next = 0
		best.credit = best.credit.sub(p.total)
	}
	p.mu.Unlock()
	return id
}

// Keep a separate cycle for consecutive picks with the same restriction.
// Changing the eligible set starts a fresh cycle, just as a rebuild does.
// eligible only reads internal flags, counts and request IDs.
type restrictedSmooth struct {
	weights []uint64
	active  []bool
	credit  []wide
	mu      sync.Mutex
}

func newRestricted(w []uint64) *restrictedSmooth {
	return &restrictedSmooth{weights: w, active: make([]bool, len(w)), credit: make([]wide, len(w))}
}

func (p *restrictedSmooth) pick(eligible func(int) bool) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	var total wide
	changed := false
	for i, w := range p.weights {
		ok := eligible(i)
		changed = changed || p.active[i] != ok
		p.active[i] = ok
		if ok {
			total = total.plus(w)
		}
	}
	best := -1
	for i, w := range p.weights {
		if !p.active[i] {
			continue
		}
		if changed {
			p.credit[i] = total
		}
		p.credit[i] = p.credit[i].plus(w)
		if best < 0 || p.credit[best].less(p.credit[i]) {
			best = i
		}
	}
	if best >= 0 {
		p.credit[best] = p.credit[best].sub(total)
	}
	return best
}
