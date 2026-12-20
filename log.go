package upstream

import (
	"math"
	"math/bits"
)

// Write (2h+1)/2^65 as 2^-k * (1-z), with 0 < z <= 1/2.
// The numerator of z fits in a word even when the denominator is 2^65.
func logParts(h uint64) (k int, num uint64, extra int) {
	k = bits.LeadingZeros64(h)
	num = ^h*2 + 1
	if k == 0 {
		return 0, num, 1
	}
	return k, num << (k - 1), 0
}

// logCost estimates -ln(u) only to separate disjoint intervals. With
// x=z/(2-z) <= 1/3, -ln(1-z)=2*atanh(x). Through x^13 the relative
// tail is at most (1/3)^14/(15*(1-1/9)) < 1.6e-8. All sums are
// positive, with no cancellation even at h=MaxUint64. Rounding through
// the final weight division adds less than 1e-13 relative error (fewer
// than 100 word conversions and normal floating-point operations).
func logCost(h uint64) float64 {
	k, num, extra := logParts(h)
	z := float64(num) * 0x1p-64
	if extra != 0 {
		z *= 0.5
	}
	x := z / (2 - z)
	y := x * x
	return float64(k)*math.Ln2 + 2*x*(1+y*(1.0/3+y*(1.0/5+y*(1.0/7+y*(1.0/9+y*(1.0/11+y/13))))))
}

// Each recursion adds one leading word of scratch space on the stack.
// The first word holds the integer part, the rest are base-2^64 digits.
type logDigit struct {
	next       *logDigit
	a, b, term uint64
}

// exactHRW compares -wa*ln(u(a)) < -wb*ln(u(b)) for unequal weights.
// Equality would imply u(a)^wa=u(b)^wb, impossible since both reduced
// denominators are 2^65. Refining the intervals therefore terminates.
func exactHRW(a, wa, b, wb uint64, tail *logDigit, words int) bool {
	d := logDigit{next: tail}
	words++
	if words >= 4 {
		d.compute(a, true, words)
		d.compute(b, false, words)
		if d.less(wa, wb, 256, 0) {
			return true
		}
		if !d.less(wa, wb, 0, 256) {
			return false
		}
	}
	return exactHRW(a, wa, b, wb, &d, words)
}

// Evaluate sum z^i/i by Horner's rule, rounding down. Each step loses
// < 1.5 ulps including the division by i, and propagates at most half
// the previous error. The tail after 64*words terms is below one ulp.
// Thus even after adding k copies of ln(2) the error is below 256 ulps
// (each series loses <3 ulps plus a tail below 2^-64 ulps).
func (d *logDigit) compute(h uint64, first bool, words int) {
	k, num, extra := logParts(h)
	for p := d; p != nil; p = p.next {
		p.term = 0
		if first {
			p.a = 0
		} else {
			p.b = 0
		}
	}
	if k != 0 {
		d.series(1<<63, 0, words)
		d.accumulate(u64(k), first)
		for p := d; p != nil; p = p.next {
			p.term = 0
		}
	}
	d.series(num, extra, words)
	d.accumulate(1, first)
}

func (d *logDigit) series(num uint64, extra, words int) {
	for i := u64(words) * 64; i > 0; i-- {
		d.step(1/i, 1%i, i, num)
		if extra != 0 {
			var carry uint64
			for p := d; p != nil; p = p.next {
				p.term, carry = p.term>>1|carry, p.term<<63
			}
		}
	}
}

// Divide from high to low on descent, add and multiply from low to
// high on return. The product's lowest word falls below the radix point.
func (d *logDigit) step(q, rem, i, num uint64) (carry, upper uint64) {
	if d.next != nil {
		digit, r := bits.Div64(rem, 0, i)
		carry, upper = d.next.step(digit, r, i, num)
	}
	sum, carry := bits.Add64(d.term, q, carry)
	hi, lo := bits.Mul64(sum, num)
	lo, c := bits.Add64(lo, upper, 0)
	d.term = hi + c
	if d.next != nil {
		d.next.term = lo
	}
	return carry, d.term
}

func (d *logDigit) accumulate(scale uint64, first bool) uint64 {
	var carry uint64
	if d.next != nil {
		carry = d.next.accumulate(scale, first)
	}
	hi, lo := bits.Mul64(d.term, scale)
	lo, c := bits.Add64(lo, carry, 0)
	dst := &d.b
	if first {
		dst = &d.a
	}
	x, c2 := bits.Add64(*dst, lo, 0)
	*dst = x
	return hi + c + c2
}

func (d *logDigit) less(wa, wb, ea, eb uint64) bool {
	ah, al := bits.Mul64(wa, ea)
	bh, bl := bits.Mul64(wb, eb)
	a, b, less := d.compare(wa, wb, wide{ah, al}, wide{bh, bl})
	return a.less(b) || a == b && less
}

func (d *logDigit) compare(wa, wb uint64, a, b wide) (wide, wide, bool) {
	less := false
	if d.next != nil {
		a, b, less = d.next.compare(wa, wb, a, b)
	}
	x := product(d.a, wa).plus(a.lo)
	y := product(d.b, wb).plus(b.lo)
	return wide{lo: x.hi}.plus(a.hi), wide{lo: y.hi}.plus(b.hi), x.lo < y.lo || x.lo == y.lo && less
}
