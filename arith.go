package upstream

import (
	"math/bits"
	"math/rand/v2"
)

// The conversions below are the places where the package narrows or changes
// the sign of a number it has already bounded. Each one names the bound, so
// that the call sites do not repeat it and the linter's overflow check is
// silenced once, here.

// u64 converts a length, count or index, which is never negative.
func u64(n int) uint64 {
	return uint64(n) //nolint:gosec // n is a length or count, never negative
}

// index converts a value below a length back to an int.
func index(v uint64) int {
	return int(v) //nolint:gosec // v is below a length, so it fits an int
}

// i32 converts a candidate index or a count clamped to the int32 range.
func i32(n int) int32 {
	return int32(n) //nolint:gosec // n is an index below the candidate count or a clamped count
}

// u32 converts a non-negative int32.
func u32(n int32) uint32 {
	return uint32(n) //nolint:gosec // n is a clamped, non-negative setting
}

// low32 returns the low 32 bits of v; the high half is a different field.
func low32(v uint64) uint32 {
	return uint32(v) //nolint:gosec // truncation to the low half is the point
}

// A sum of at most MaxInt uint64 weights fits in two words.
type wide struct{ hi, lo uint64 }

func product(a, b uint64) wide {
	hi, lo := bits.Mul64(a, b)
	return wide{hi, lo}
}

func (a wide) less(b wide) bool {
	return a.hi < b.hi || a.hi == b.hi && a.lo < b.lo
}

func (a wide) add(b wide) wide {
	lo, c := bits.Add64(a.lo, b.lo, 0)
	return wide{a.hi + b.hi + c, lo}
}

func (a wide) sub(b wide) wide {
	lo, c := bits.Sub64(a.lo, b.lo, 0)
	return wide{a.hi - b.hi - c, lo}
}

func (a wide) plus(x uint64) wide {
	lo, c := bits.Add64(a.lo, x, 0)
	return wide{a.hi + c, lo}
}

// below draws uniformly from [0,a). With two words at least half the
// draws succeed, even if the low word of the bound is zero.
func (a wide) below() wide {
	if a.hi == 0 {
		return wide{lo: rand.Uint64N(a.lo)}
	}
	for {
		x := wide{rand.Uint64N(a.hi + 1), rand.Uint64()}
		if x.less(a) {
			return x
		}
	}
}

func weightSum(c []Candidate) (sum wide) {
	for i := range c {
		sum = sum.plus(c[i].weight())
	}
	return sum
}
