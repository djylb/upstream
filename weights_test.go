package upstream

import (
	"math"
	"math/big"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

func integer(x uint64) *big.Int { return new(big.Int).SetUint64(x) }

func bigWide(x wide) *big.Int {
	return new(big.Int).Add(new(big.Int).Lsh(integer(x.hi), 64), integer(x.lo))
}

func weighted(ws ...uint64) []Candidate {
	c := candidates(make([]int, len(ws))...)
	for i, w := range ws {
		c[i].Weight = w
	}
	return c
}

func TestSmoothReference(t *testing.T) {
	const m = MaxWeight
	sets := [][]uint64{
		{m, m - 1, m / 3}, {0, m, 0, m, 7, m - 1}, {m, 1}, {m, 2}, {m - 1, m - 3, m - 5},
		{m, m / 3, m / 3}, {m, m, m}, {0, 1, 2, 3}, {10000019, 10000079, 10000019, 10000079},
	}
	rng := rand.New(rand.NewPCG(3, 7))
	for range 30 {
		ws := make([]uint64, 2+rng.IntN(15))
		for i := range ws {
			ws[i] = rng.Uint64()
		}
		sets = append(sets, ws)
	}
	for _, ws := range sets {
		p := WeightedRoundRobin().Build(weighted(ws...))
		switch x := p.(type) {
		case *counterPicker:
			x.next.Store(x.n - 1)
		case *sequencePicker:
			x.next.Store(x.n - 1)
		case *smoothPicker:
		default:
			t.Fatalf("unexpected picker %T", p)
		}
		current := make([]big.Int, len(ws))
		weights := make([]*big.Int, len(ws))
		var total big.Int
		for i, w := range ws {
			weights[i] = integer(max(w, 1))
			total.Add(&total, weights[i])
		}
		for step := range 1000 {
			best := 0
			for i, w := range weights {
				current[i].Add(&current[i], w)
				if current[i].Cmp(&current[best]) > 0 {
					best = i
				}
			}
			current[best].Sub(&current[best], &total)
			if got := p.Pick(0, 0); got != best {
				t.Fatalf("%v step %d got %d want %d", ws, step, got, best)
			}
		}
		if n := testing.AllocsPerRun(50, func() { p.Pick(0, 0) }); n != 0 {
			t.Fatalf("%T allocated %v", p, n)
		}
	}
}

func TestWideMassAndRing(t *testing.T) {
	rng := rand.New(rand.NewPCG(11, 11))
	for range 100 {
		ws := []uint64{0, 1, MaxWeight, MaxWeight - 1, rng.Uint64(), rng.Uint64()}
		c := weighted(ws...)
		a := Random().Build(c).(*aliasPicker)
		sum := new(big.Int)
		mass := make([]big.Int, len(c))
		for _, w := range ws {
			sum.Add(sum, integer(max(1, w)))
		}
		for i, x := range a.prob {
			mass[i].Add(&mass[i], bigWide(x))
			j := a.alias[i]
			mass[j].Add(&mass[j], new(big.Int).Sub(sum, bigWide(x)))
		}
		h := ConsistentHash(HashConfig{VirtualNodes: 127}).(consistentHash)
		counts, _ := h.ringCounts(c)
		for i, w := range ws {
			want := integer(max(1, w))
			want.Mul(want, integer(u64(len(ws))))
			if want.Cmp(&mass[i]) != 0 {
				t.Fatal("alias mass", i, &mass[i], want)
			}
			want.Mul(want, big.NewInt(127))
			want.Add(want, new(big.Int).Rsh(sum, 1)).Quo(want, sum)
			if int64(counts[i]) != max(want.Int64(), 1) {
				t.Fatal("ring", counts, want)
			}
		}
		for _, factor := range []float64{1, 1.25, math.Nextafter(1, 2), 1 << 60, math.MaxFloat64} {
			p := ringPicker{weightSum: a.total, loadPicker: newLoadPicker(c), factor: factor}
			total := wide{lo: 1}
			for j := range c {
				c[j].InFlight.Store(rng.Int64())
				total = total.plus(p.load(j))
			}
			for j, w := range p.weights {
				lhs := new(big.Rat).SetInt(new(big.Int).Mul(integer(p.load(j)), sum))
				rhs := new(big.Rat).SetInt(new(big.Int).Mul(bigWide(total), integer(w)))
				rhs.Mul(rhs, new(big.Rat).SetFloat64(factor))
				if p.under(j, total) != (lhs.Cmp(rhs) < 0) {
					t.Fatalf("load boundary %g %d", factor, j)
				}
			}
		}
		if got := a.Pick(0, 0); got < 0 || got >= len(ws) {
			t.Fatal(got)
		}
	}
}

func TestExactLeastConn(t *testing.T) {
	c := weighted(MaxWeight, MaxWeight-1)
	p := LeastConn().Build(c)
	c[0].InFlight.Store(math.MaxInt64)
	c[1].InFlight.Store(math.MaxInt64)
	for range 40 {
		if p.Pick(0, 0) != 0 {
			t.Fatal("one unit of weight lost")
		}
	}
	c[0].InFlight.Store(1)
	c[1].InFlight.Store(0)
	c[1].Weight = 1
	if LeastConn().Build(c).Pick(0, 0) != 1 {
		t.Fatal("idle candidate lost to projected load")
	}
}

// Compare the logarithmic order by raising the dyadic fractions to
// integer powers instead, including hashes within one unit of each other.
func TestRendezvousPowerOrder(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 7))
	power := func(h, w uint64) *big.Int {
		numerator := integer(h)
		numerator.Lsh(numerator, 1).Add(numerator, big.NewInt(1))
		return numerator.Exp(numerator, integer(w), nil)
	}
	for range 200 {
		a, b := rng.Uint64(), rng.Uint64()
		x, y := 1+rng.Uint64N(31), 32+rng.Uint64N(31)
		for _, pair := range [][2]uint64{{a, b}, {0, a}, {a, MaxWeight}, {a, a + 1}, {MaxWeight - 3, MaxWeight - 2}} {
			l, r := pair[0], pair[1]
			lhs, rhs := power(l, y), power(r, x)
			rhs.Lsh(rhs, uint(65*(y-x)))
			want := lhs.Cmp(rhs) > 0
			got := exactHRW(l, y, r, x, nil, 0)
			if got != want {
				t.Fatalf("%d/%d vs %d/%d got %v", l, x, r, y, got)
			}
		}
	}
	// Same hash and different weights, and equal weights with hashes
	// differing only in the last bit, must never tie by ID.
	p := Rendezvous(RendezvousConfig{}).Build(weighted(MaxWeight-1, MaxWeight)).(*rendezvousPicker)
	for _, h := range []uint64{0, 1, 1 << 63, MaxWeight - 1} {
		if !p.beats(p.score(h, MaxWeight), 1, p.score(h, MaxWeight-1), 0) {
			t.Fatal("weight tie")
		}
		// Raising the higher hash and increasing its weight both improve rank.
		if n := testing.AllocsPerRun(20, func() {
			if !p.beats(p.score(h+1, MaxWeight), 1, p.score(h, MaxWeight-1), 0) {
				t.Fatal("near tie")
			}
		}); n != 0 {
			t.Fatal("close comparison allocated", n)
		}
	}
	p = Rendezvous(RendezvousConfig{}).Build(weighted(1, 1)).(*rendezvousPicker)
	if !p.beats(p.score(2, 1), 1, p.score(1, 1), 0) {
		t.Fatal("low bit lost")
	}
}

func TestMaxSlowStart(t *testing.T) {
	clock := timeshim.NewFake(time.Unix(0, 0))
	p := New[int](Config{Clock: clock})
	defer p.Close()
	if err := p.Put(Target[int]{ID: "a", Weight: MaxWeight}); err != nil {
		t.Fatal(err)
	}
	b, _ := p.Backend("a")
	start := clock.Now().Add(-time.Second)
	b.core.rampStart.Store(&start)
	c := []Candidate{candidateOf(b)}
	if !p.applySlowStart([]*Backend[int]{b}, c, 2*time.Second) || c[0].Weight != MaxWeight/2 {
		t.Fatal(c)
	}
}

func TestLongSmoothConcurrent(t *testing.T) {
	c := weighted(MaxWeight, MaxWeight-1, MaxWeight, MaxWeight-2)
	p := WeightedRoundRobin().Build(c)
	counts := make([][]int, 8)
	var wg sync.WaitGroup
	for i := range counts {
		wg.Go(func() { counts[i] = countPicks(p, len(c), 1024) })
	}
	wg.Wait()
	got := make([]int, len(c))
	for _, cs := range counts {
		for j, x := range cs {
			got[j] += x
		}
	}
	if !slices.Equal(got, countPicks(WeightedRoundRobin().Build(c), len(c), 8192)) {
		t.Fatal(got)
	}
}

func TestLargeRendezvousAttempts(t *testing.T) {
	ws := make([]uint64, rankStack+13)
	for i := range ws {
		ws[i] = MaxWeight - u64(i)
	}
	p := Rendezvous(RendezvousConfig{}).Build(weighted(ws...)).(Ranker)
	order := make([]int, len(ws))
	p.Rank(16, order)
	for i, want := range order {
		if got := p.Pick(16, i); got != want {
			t.Fatalf("rank %d got %d want %d", i, got, want)
		}
	}
	if n := testing.AllocsPerRun(20, func() { p.Pick(16, rankStack) }); n != 0 {
		t.Fatal(n)
	}
}

// For t=2^-65 the two uniforms are 1-t and 1-3t. At a weight ratio
// of three the former wins because (1-t)^3 > 1-3t. A single unit less
// reverses the comparison: -ln(1-3t) < 3t/(1-3t) and -ln(1-t)>t.
func TestRendezvousUnitDifference(t *testing.T) {
	for _, w := range []uint64{MaxWeight / 3, MaxWeight/3 - 1} {
		p := Rendezvous(RendezvousConfig{}).Build(weighted(MaxWeight, w)).(*rendezvousPicker)
		if got := p.beats(p.score(MaxWeight, w), 1, p.score(MaxWeight-1, MaxWeight), 0); got != (w == MaxWeight/3) {
			t.Fatalf("weight %d comparison %v", w, got)
		}
	}
}

func TestRingHalfPoint(t *testing.T) {
	// With four ring points the first share straddles 1.5 points.
	const unit = uint64(1) << 61
	h := ConsistentHash(HashConfig{VirtualNodes: 2}).(consistentHash)
	for i, x := range []uint64{3*unit - 1, 3 * unit, 3*unit + 1} {
		counts, _ := h.ringCounts(weighted(x, MaxWeight-x+1))
		if counts[0] != []int32{1, 2, 2}[i] {
			t.Fatalf("weight %d got %v", x, counts)
		}
	}
}
