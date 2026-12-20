package upstream

import "math/rand/v2"

// Exclusion is a member's first obstacle to normal admission.
type Exclusion string

// Reasons returned by [Request.Reason], with Eligible for no exclusion.
const (
	Eligible        Exclusion = ""
	AlreadyTried    Exclusion = "already-tried"
	Refused         Exclusion = "refused"
	Offline         Exclusion = "offline"
	AtCapacity      Exclusion = "at-capacity"
	Unhealthy       Exclusion = "unhealthy"
	OutsidePriority Exclusion = "outside-priority"
)

// Refuse excludes an ID from this request, including retries and health
// fallback, without consuming an attempt or changing the pool. Use it
// when the pool behind a member cannot serve this request.
func (r *Request[T]) Refuse(id string) {
	if !r.denied.has(id) {
		r.denied.add(id)
	}
}

func (r *Request[T]) excludes(id string) bool {
	return r.tried.has(id) || r.denied.has(id)
}

// Reason checks the current state of id, independent of the balancer's
// ranking and the retry budget. Refused includes draining and exhausted
// half-open trials. Missing members count as offline. Health fallback
// can bypass Unhealthy and exhausted trials, never an explicit Refuse.
// This is a live observation, not a reservation.
func (r *Request[T]) Reason(id string) Exclusion {
	if r.tried.has(id) {
		return AlreadyTried
	}
	if r.denied.has(id) {
		return Refused
	}
	b := r.p.byID.load(id)
	if b == nil {
		return Offline
	}
	c := b.core
	f := c.flags.Load()
	switch {
	case f&(flagRemoved|flagOffline) != 0:
		return Offline
	case f&flagDraining != 0:
		return Refused
	case r.pinned && r.p.view.Load().lowest && b.priority != r.priority:
		return OutsidePriority
	case f&flagUnhealthy != 0 || c.det.State() == OutlierEjected:
		return Unhealthy
	case b.full():
		return AtCapacity
	case c.det.trialsFull():
		return Refused
	}
	return Eligible
}

// filtered applies the tier's algorithm to the remaining candidates.
// No caller code runs while the smooth picker updates its credits.
func (t *tier[T]) filtered(hash uint64, tried *Request[T], ignoreHealth bool) (Lease[T], refusal) {
	eligible := func(i int) bool {
		b := t.members[i]
		return (tried == nil || !tried.excludes(b.id)) && !b.full() && b.core.canRoute(ignoreHealth)
	}
	i := -1
	switch p := t.picker.(type) {
	case *rendezvousPicker:
		i = p.best(hash, eligible)
	case *sequencePicker:
		i = p.restricted.pick(eligible)
	case *smoothPicker:
		i = p.restricted.pick(eligible)
	case *leastConnPicker:
		i = p.best(eligible)
	case *p2cPicker:
		i = p.sample(eligible)
	case *aliasPicker:
		i = p.sample(eligible)
	case uniformPicker:
		n := 0
		for j := range t.members {
			if eligible(j) {
				n++
				if rand.IntN(n) == 0 {
					i = j
				}
			}
		}
	case *ringPicker:
		var lease Lease[T]
		p.visit(p.position(hash), func(i int) bool {
			var ok bool
			lease, ok = t.try(i, tried, ignoreHealth)
			return ok
		})
		if lease.b != nil {
			return lease, admitted
		}
	default:
		// A custom picker and a plain counter express their preference
		// through successive attempts. A first pick already made attempt zero.
		start := 0
		if tried == nil {
			start = 1
		}
		if rk := t.ranking; rk != nil && rk.busy.CompareAndSwap(false, true) {
			if l, ok := t.ranked(rk, start, hash, tried, ignoreHealth); ok {
				return l, admitted
			}
		} else {
			for attempt := start; attempt < len(t.members); attempt++ {
				if l, ok := t.try(t.picker.Pick(hash, attempt), tried, ignoreHealth); ok {
					return l, admitted
				}
			}
		}
	}
	if i >= 0 {
		if l, ok := t.try(i, tried, ignoreHealth); ok {
			return l, admitted
		}
	}
	// Recheck live admission after a race and distinguish saturation.
	return scan(t.members, hash, tried, ignoreHealth)
}

// Weighted reservoir sampling needs only one pass over live admission.
func (p *aliasPicker) sample(eligible func(int) bool) int {
	best := -1
	var sum wide
	for i, w := range p.weights {
		if eligible(i) {
			sum = sum.plus(w)
			if sum.below().less(wide{lo: w}) {
				best = i
			}
		}
	}
	return best
}

// Sample an ordered pair uniformly without replacement.
func (p *p2cPicker) sample(eligible func(int) bool) int {
	a, b, n := -1, -1, 0
	for i := range p.weights {
		if !eligible(i) {
			continue
		}
		n++
		switch rand.IntN(n) {
		case 0:
			if n == 2 {
				b = a
			}
			a = i
		case 1:
			b = i
		}
	}
	if b >= 0 && p.lighter(b, a) {
		return b
	}
	return a
}
