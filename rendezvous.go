package upstream

import (
	"encoding/binary"
	"math/bits"
	"math/rand/v2"
	"slices"
)

// RendezvousConfig configures Rendezvous.
type RendezvousConfig struct {
	// Key is the SipHash key that seeds the placement. Every process that
	// should map a key to the same candidate uses the same Key; a secret
	// Key keeps outsiders from choosing keys that land on one candidate.
	// The zero Key is valid.
	Key [16]byte
}

// Rendezvous returns a Balancer that maps keys to candidates by
// highest-random-weight (rendezvous) hashing.
//
// For a key k and a candidate with ID id and weight w, the score is
// -w / ln(u), where u = (2h+1)/2⁶⁵ and h = SipHash-2-4(Key, k ‖ id).
// The candidate with the highest score wins, and
// equal scores go to the smaller ID, so the choice depends only on the key,
// the IDs, the weights and cfg.Key, never on the order of the candidates or
// on the process. A candidate wins a share of the keys proportional to its
// weight; adding or removing a candidate moves only the keys that go to or
// come from that candidate, and changing one weight moves keys only to or
// from that candidate.
//
// Pick hashes the key it is given again, so any 64-bit key works. A first
// pick costs one hash per candidate and does not allocate. Retries
// (attempts above 0) take expected O(n log n) time and return the next
// best candidates in score order, the ones the key
// would move to if the earlier ones left; attempts past the last candidate
// start over. Unlike ConsistentHash, nothing is precomputed beyond the
// IDs, and Update prepares only the candidates that changed. Its Pickers
// implement Ranker. A Pool scores eligible fallback candidates directly.
func Rendezvous(cfg RendezvousConfig) Balancer { return rendezvous{cfg: cfg} }

type rendezvous struct{ cfg RendezvousConfig }

func (rendezvous) String() string { return "rendezvous" }

// rendezvousMember is a candidate's ID prepared for hashing: the message is
// the 8-byte key followed by the ID, so the ID's whole 8-byte blocks, its
// tail and the length byte of SipHash's last block are fixed per candidate.
type rendezvousMember struct {
	id     string
	words  []uint64
	last   uint64
	weight uint64
}

func (r rendezvous) Build(c []Candidate) Picker {
	p := r.newPicker(make([]rendezvousMember, len(c)))
	for i := range c {
		p.members[i] = newRendezvousMember(&c[i])
	}
	p.setEqual(c)
	return p
}

// Update copies the prepared IDs of the candidates that d keeps and
// prepares only the added ones; without d it builds.
func (r rendezvous) Update(prev Picker, c []Candidate, d *Delta) Picker {
	p := r.newPicker(nil)
	old, ok := prev.(*rendezvousPicker)
	if !ok || d == nil || old.k0 != p.k0 || old.k1 != p.k1 {
		return r.Build(c)
	}
	p.members = splice(old.members, d, func(i int) rendezvousMember { return newRendezvousMember(&c[i]) })
	p.setEqual(c)
	return p
}

func (r rendezvous) newPicker(members []rendezvousMember) *rendezvousPicker {
	return &rendezvousPicker{
		k0:      binary.LittleEndian.Uint64(r.cfg.Key[:8]),
		k1:      binary.LittleEndian.Uint64(r.cfg.Key[8:]),
		members: members,
	}
}

func newRendezvousMember(c *Candidate) rendezvousMember {
	id := c.ID
	m := rendezvousMember{id: id, weight: c.weight()}
	for len(id) >= 8 {
		m.words = append(m.words, leUint64(id))
		id = id[8:]
	}
	for j := len(id) - 1; j >= 0; j-- {
		m.last = m.last<<8 | uint64(id[j])
	}
	m.last |= uint64(8+len(c.ID)) << 56
	return m
}

// setEqual records whether all weights are equal, so that the hash alone
// orders the candidates.
func (p *rendezvousPicker) setEqual(c []Candidate) {
	p.equal = true
	for i := range c {
		if c[i].weight() != c[0].weight() {
			p.equal = false
			return
		}
	}
}

func leUint64(s string) uint64 {
	_ = s[7]
	return uint64(s[0]) | uint64(s[1])<<8 | uint64(s[2])<<16 | uint64(s[3])<<24 |
		uint64(s[4])<<32 | uint64(s[5])<<40 | uint64(s[6])<<48 | uint64(s[7])<<56
}

type rendezvousPicker struct {
	members []rendezvousMember
	k0, k1  uint64
	equal   bool // all weights equal: the hash alone orders the candidates
}

// hash is SipHash-2-4 of the message key ‖ ID of member m.
func (p *rendezvousPicker) hash(key uint64, m *rendezvousMember) uint64 {
	v0 := p.k0 ^ 0x736f6d6570736575
	v1 := p.k1 ^ 0x646f72616e646f6d
	v2 := p.k0 ^ 0x6c7967656e657261
	v3 := p.k1 ^ 0x7465646279746573
	block := func(w uint64) {
		v3 ^= w
		v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
		v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
		v0 ^= w
	}
	block(key)
	for _, w := range m.words {
		block(w)
	}
	block(m.last)
	v2 ^= 0xff
	for range 4 {
		v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
	}
	return v0 ^ v1 ^ v2 ^ v3
}

func sipRound(v0, v1, v2, v3 uint64) (uint64, uint64, uint64, uint64) {
	v0 += v1
	v1 = bits.RotateLeft64(v1, 13)
	v1 ^= v0
	v0 = bits.RotateLeft64(v0, 32)
	v2 += v3
	v3 = bits.RotateLeft64(v3, 16)
	v3 ^= v2
	v0 += v3
	v3 = bits.RotateLeft64(v3, 21)
	v3 ^= v0
	v2 += v1
	v1 = bits.RotateLeft64(v1, 17)
	v1 ^= v2
	v2 = bits.RotateLeft64(v2, 32)
	return v0, v1, v2, v3
}

// Keep the original hash for exact comparisons inside the error bound.
type hrwScore struct {
	h    uint64
	cost float64
}

func (p *rendezvousPicker) score(h, w uint64) hrwScore {
	if p.equal {
		return hrwScore{h: h}
	}
	return hrwScore{h: h, cost: logCost(h) / float64(w)}
}

func (p *rendezvousPicker) beats(a hrwScore, i int, b hrwScore, j int) bool {
	x, y := &p.members[i], &p.members[j]
	switch {
	case x.weight == y.weight:
		if a.h != b.h {
			return a.h > b.h
		}
	case a.h == b.h:
		return x.weight > y.weight
	case a.cost*1.0000001 < b.cost:
		return true
	case b.cost*1.0000001 < a.cost:
		return false
	default:
		return exactHRW(a.h, y.weight, b.h, x.weight, nil, 0)
	}
	if x.id != y.id {
		return x.id < y.id
	}
	return i < j
}

func (p *rendezvousPicker) Pick(key uint64, attempt int) int {
	n := len(p.members)
	if attempt < 0 {
		attempt = 0
	}
	attempt %= n
	if attempt == 0 {
		return p.best(key, nil)
	}
	if n > rankStack {
		return p.selectRank(key, attempt)
	}
	var buf [rankStack]rankEntry
	return p.ranked(key, buf[:0])[attempt].index
}

// selectRank narrows the range of possible answers without a ranking
// buffer. Each pass samples a uniform pivot inside the remaining range
// and counts its absolute rank. Only the work depends on the random
// draws. Pool retries use best instead, with their known exclusions.
func (p *rendezvousPicker) selectRank(key uint64, rank int) int {
	lo, hi := rankEntry{index: -1}, rankEntry{index: -1}
	pivot := p.entry(key, rand.IntN(len(p.members)))
	for {
		before := 0
		var above, below rankEntry
		na, nb := 0, 0
		for i := range p.members {
			if i == pivot.index {
				continue
			}
			x := p.entry(key, i)
			if p.beats(x.score, i, pivot.score, pivot.index) {
				before++
				if lo.index < 0 || p.beats(lo.score, lo.index, x.score, i) {
					na++
					if rand.IntN(na) == 0 {
						above = x
					}
				}
			} else if hi.index < 0 || p.beats(x.score, i, hi.score, hi.index) {
				nb++
				if rand.IntN(nb) == 0 {
					below = x
				}
			}
		}
		switch {
		case before == rank:
			return pivot.index
		case before > rank:
			hi, pivot = pivot, above
		default:
			lo, pivot = pivot, below
		}
	}
}

func (p *rendezvousPicker) entry(key uint64, i int) rankEntry {
	m := &p.members[i]
	return rankEntry{score: p.score(p.hash(key, m), m.weight), index: i}
}

// best returns the highest-ranked eligible index, or -1 if none qualifies.
func (p *rendezvousPicker) best(key uint64, eligible func(int) bool) int {
	best := -1
	var score hrwScore
	for i := range p.members {
		if eligible != nil && !eligible(i) {
			continue
		}
		m := &p.members[i]
		s := p.score(p.hash(key, m), m.weight)
		if best < 0 || p.beats(s, i, score, best) {
			best, score = i, s
		}
	}
	return best
}

// Rank writes the candidates in score order, as Pick returns them for
// attempts 0 to n-1: one hash per candidate and a sort, O(n log n), where
// calling Pick for every attempt would cost at least quadratic work. It allocates only
// for more than rankStack candidates.
func (p *rendezvousPicker) Rank(key uint64, dst []int) {
	var buf [rankStack]rankEntry
	for i, r := range p.ranked(key, buf[:0]) {
		dst[i] = r.index
	}
}

// rankEntry is a candidate's score for one key.
type rankEntry struct {
	score hrwScore
	index int
}

// rankStack is the number of candidates ranked in a buffer on the stack;
// larger tiers allocate a buffer of their size for each ranking, which the
// O(n log n) ranking outweighs.
const rankStack = 64

// ranked returns the candidates sorted by rank for key, in buf if it has
// room.
func (p *rendezvousPicker) ranked(key uint64, buf []rankEntry) []rankEntry {
	r := slices.Grow(buf, len(p.members))[:len(p.members)]
	for i := range p.members {
		r[i] = p.entry(key, i)
	}
	slices.SortFunc(r, func(a, b rankEntry) int {
		switch {
		case a.index == b.index:
			return 0
		case p.beats(a.score, a.index, b.score, b.index):
			return -1
		}
		return 1
	})
	return r
}
