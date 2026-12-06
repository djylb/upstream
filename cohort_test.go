package upstream

import (
	"strconv"
	"sync"
	"testing"
	"time"
)

// degradeOnce ejects on the first Degraded outcome unless the cohort
// keeps the member.
var degradeOnce = OutlierConfig{FailurePercent: 50, MinRequests: 1, ConsecutiveFailures: 1, BaseEjection: time.Hour}

func newCohortPool(t *testing.T, c *Cohort, id string) *Pool[string] {
	t.Helper()
	p := New[string](Config{Cohort: c, Outlier: degradeOnce})
	t.Cleanup(p.Close)
	if err := p.Sync(targets(id)); err != nil {
		t.Fatal(err)
	}
	return p
}

func releaseOn(t *testing.T, p *Pool[string], id string, o Outcome) {
	t.Helper()
	l, err := p.Acquire(id)
	if err != nil {
		t.Fatal(err)
	}
	l.Release(o)
}

func outlierState(p *Pool[string], id string) OutlierState {
	b, _ := p.Backend(id)
	return b.Status().Outlier.State
}

// A pool without a Cohort is its own: Degraded never ejects its last
// eligible member, a Failure still does.
func TestCohortOwnPool(t *testing.T) {
	p := New[string](Config{Outlier: degradeOnce})
	defer p.Close()
	if err := p.Sync(targets("a", "b")); err != nil {
		t.Fatal(err)
	}
	releaseOn(t, p, "a", Degraded)
	releaseOn(t, p, "b", Degraded)
	if outlierState(p, "a") != OutlierEjected || outlierState(p, "b") != OutlierOK {
		t.Fatalf("states a=%v b=%v, want a ejected and b kept", outlierState(p, "a"), outlierState(p, "b"))
	}
	if b, _ := p.Backend("b"); b.Status().Outlier.Refused != 1 {
		t.Fatalf("refused = %d, want 1", b.Status().Outlier.Refused)
	}
	releaseOn(t, p, "b", Failure)
	if outlierState(p, "b") != OutlierEjected {
		t.Fatal("a failure did not eject the last member")
	}
}

// Pools of one Cohort count each other's members; a closed pool or one
// moved to another cohort no longer does.
func TestCohortAcrossPools(t *testing.T) {
	var c Cohort
	a := newCohortPool(t, &c, "a")
	b := newCohortPool(t, &c, "b")
	z := newCohortPool(t, &c, "z")

	releaseOn(t, a, "a", Degraded)
	if outlierState(a, "a") != OutlierEjected {
		t.Fatal("a kept although b and z are eligible")
	}
	if err := z.SetConfig(Config{Outlier: degradeOnce}); err != nil { // z leaves for its own cohort
		t.Fatal(err)
	}
	releaseOn(t, b, "b", Degraded)
	if outlierState(b, "b") != OutlierOK {
		t.Fatal("b ejected as the cohort's last eligible member")
	}
	if err := z.SetConfig(Config{Cohort: &c, Outlier: degradeOnce}); err != nil {
		t.Fatal(err)
	}
	releaseOn(t, b, "b", Degraded)
	if outlierState(b, "b") != OutlierEjected {
		t.Fatal("b kept although z rejoined")
	}
	lz, err := z.Acquire("z")
	if err != nil {
		t.Fatal(err)
	}
	z.Close()
	lz.Release(Degraded) // a lease is still released after Close
	if outlierState(z, "z") != OutlierOK {
		t.Fatal("closed pool's member ejected")
	}
	a.ResetOutlier("a")
	b.ResetOutlier("b")
	releaseOn(t, a, "a", Degraded)
	releaseOn(t, b, "b", Degraded)
	if outlierState(a, "a") == outlierState(b, "b") {
		t.Fatalf("a=%v b=%v after the closed pool left: want exactly one ejected", outlierState(a, "a"), outlierState(b, "b"))
	}
}

// Members answering Degraded at once, each alone in its pool, leave
// exactly one eligible: the check and the ejection are one step.
func TestCohortConcurrentDegraded(t *testing.T) {
	const members, rounds = 8, 200
	var c Cohort
	pools := make([]*Pool[string], members)
	for i := range pools {
		pools[i] = newCohortPool(t, &c, strconv.Itoa(i))
	}
	for range rounds {
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i, p := range pools {
			id := strconv.Itoa(i)
			l, err := p.Acquire(id)
			if err != nil {
				t.Fatal(err)
			}
			wg.Go(func() {
				<-start
				l.Release(Degraded)
			})
		}
		close(start)
		wg.Wait()
		ok := 0
		for i, p := range pools {
			if outlierState(p, strconv.Itoa(i)) == OutlierOK {
				ok++
			}
			p.ResetOutlier(strconv.Itoa(i))
		}
		if ok != 1 {
			t.Fatalf("%d members left eligible, want 1", ok)
		}
	}
}

// A Degraded outcome racing a Failure on the other member: whichever
// order the cohort serializes them in, the Degraded one never ejects the
// last eligible member: a is either ejected, while b was still eligible,
// or refused.
func TestCohortDegradedRacesFailure(t *testing.T) {
	var c Cohort
	a := newCohortPool(t, &c, "a")
	b := newCohortPool(t, &c, "b")
	var refused uint64
	for range 500 {
		la, err := a.Acquire("a")
		if err != nil {
			t.Fatal(err)
		}
		lb, err := b.Acquire("b")
		if err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() { <-start; la.Release(Degraded) })
		wg.Go(func() { <-start; lb.Release(Failure) })
		close(start)
		wg.Wait()
		if outlierState(b, "b") != OutlierEjected {
			t.Fatal("the failure did not eject b")
		}
		sa, _ := a.Backend("a")
		st := sa.Status().Outlier
		if (st.State == OutlierEjected) == (st.Refused > refused) {
			t.Fatalf("a: %+v", st)
		}
		refused = st.Refused
		a.ResetOutlier("a")
		b.ResetOutlier("b")
	}
}
