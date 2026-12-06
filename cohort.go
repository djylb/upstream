package upstream

import "sync"

// A Cohort joins pools whose members stand in for one another, such as the
// pools of the targets behind one service, so that a Degraded outcome never
// ejects the last of them: an ejection caused by Degraded happens only
// while another member of the cohort is eligible, that is not draining,
// offline, down or ejected (Available counts the same members). Passive
// ejections within a cohort are serialized, so that check and the
// ejection are one step: two members answering Degraded at once, or one
// answering Degraded while another fails, never leave the cohort without
// an eligible member through a Degraded outcome. Failures still eject the
// last member, subject to OutlierConfig.MaxEjectionPercent.
//
// A pool joins the cohort of its Config.Cohort when created or
// reconfigured and leaves it on Close; a pool given none forms a cohort of
// its own. The zero value is an empty cohort ready for use. A Cohort must
// not be copied after first use.
type Cohort struct {
	mu      sync.Mutex
	members map[cohortMember]struct{} // guarded by mu
}

// cohortMember is a pool of a cohort.
type cohortMember interface {
	// eligibleBesides reports whether a member other than the one
	// judged by d is eligible. It takes no pool or detector lock.
	eligibleBesides(d *OutlierDetector) bool
}

func (c *Cohort) join(m cohortMember) {
	c.mu.Lock()
	if c.members == nil {
		c.members = make(map[cohortMember]struct{})
	}
	c.members[m] = struct{}{}
	c.mu.Unlock()
}

func (c *Cohort) leave(m cohortMember) {
	c.mu.Lock()
	delete(c.members, m)
	c.mu.Unlock()
}

// eligibleBesidesLocked reports whether a member of the cohort other than
// the one judged by d is eligible. c.mu is held.
func (c *Cohort) eligibleBesidesLocked(d *OutlierDetector) bool {
	for m := range c.members {
		if m.eligibleBesides(d) {
			return true
		}
	}
	return false
}
