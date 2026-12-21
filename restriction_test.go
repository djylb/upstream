package upstream

import (
	"errors"
	"math"
	"slices"
	"testing"
)

func TestStrictAllDown(t *testing.T) {
	for name, bal := range testBalancers() {
		t.Run(name, func(t *testing.T) {
			cfg := Config{Balancer: bal, Retry: RetryConfig{Attempts: 8}}
			p := New[int](cfg)
			defer p.Close()
			ts := []Target[int]{
				{ID: "backup", Priority: math.MaxInt64},
				{ID: "offline", Priority: math.MinInt64},
				{ID: "a", Priority: math.MinInt64 + 1, Weight: MaxWeight},
				{ID: "b", Priority: math.MinInt64 + 1, Weight: MaxWeight - 1},
			}
			if err := p.Sync(ts); err != nil {
				t.Fatal(err)
			}
			for i, x := range ts {
				b, _ := p.Backend(x.ID)
				if b.Priority() != x.Priority || b.Status().Priority != x.Priority || b.Weight() != max(1, x.Weight) || b.Status().Weight != b.Weight() {
					t.Fatal(b.Status())
				}
				if i == 1 {
					p.MarkOffline(b, nil)
				} else if i > 0 {
					p.ReportCheck(b, HealthDown, CheckResult{})
				}
			}
			l, err := p.Pick()
			if err != nil || l.Backend().ID() != "backup" {
				t.Fatal("healthy backup", err)
			}
			p.ReportCheck(l.Backend(), HealthDown, CheckResult{})
			l.Release(Success)
			if _, err = p.Pick(); !errors.Is(err, ErrUnavailable) {
				t.Fatal("fallback disabled", err)
			}
			cfg.Fallback = FallbackLowest
			if err = p.SetConfig(cfg); err != nil {
				t.Fatal(err)
			}
			r := p.Request("key")
			for range 2 {
				l, err = r.Next()
				if err != nil || l.Backend().Priority() != math.MinInt64+1 {
					t.Fatal("left lowest tier", err)
				}
				l.Release(Neutral)
			}
			if r.Reason("a") != AlreadyTried || r.Reason("b") != AlreadyTried || r.Reason("backup") != OutsidePriority {
				t.Fatal("unexpected reasons")
			}
			if _, err = r.Next(); !errors.Is(err, ErrUnavailable) {
				t.Fatal("retry leaked to backup", err)
			}
			r = p.Request("")
			r.Refuse("a")
			r.Refuse("b")
			l, err = r.Next()
			if err != nil || l.Backend().ID() != "backup" {
				t.Fatal("no usable priority", err)
			}
			l.Release(Neutral)
		})
	}
}

func TestRequestExclusions(t *testing.T) {
	p := New[int](Config{Retry: RetryConfig{Attempts: 4}})
	defer p.Close()
	ts := []Target[int]{{ID: "full", MaxInFlight: 1}, {ID: "off"}, {ID: "down"}, {ID: "deny"}, {ID: "try", Weight: MaxWeight}}
	if err := p.Sync(ts); err != nil {
		t.Fatal(err)
	}
	held, err := p.Acquire("full")
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release(Success)
	off, _ := p.Backend("off")
	down, _ := p.Backend("down")
	p.MarkOffline(off, nil)
	p.ReportCheck(down, HealthDown, CheckResult{})
	r := p.Request("")
	r.Refuse("deny")
	if r.Reason("try") != Eligible {
		t.Fatal("eligible")
	}
	l, err := r.Next()
	if err != nil || l.Backend().ID() != "try" {
		t.Fatal(err)
	}
	defer l.Release(Neutral)
	for id, want := range map[string]Exclusion{"full": AtCapacity, "off": Offline, "down": Unhealthy, "deny": Refused, "try": AlreadyTried} {
		if got := r.Reason(id); got != want {
			t.Fatalf("%s got %q want %q", id, got, want)
		}
	}
	p.Remove("try")
	if err = p.Put(Target[int]{ID: "try", Weight: MaxWeight - 1}); err != nil {
		t.Fatal(err)
	}
	if _, err = r.Next(); !errors.Is(err, ErrSaturated) {
		t.Fatal(err)
	}
	held.Release(Success)
	retry, err := r.Next()
	if err != nil || retry.Backend().ID() != "full" || r.Tried() != 2 {
		t.Fatal("retry", err)
	}
	retry.Release(Success)
}

func TestRestrictedSmooth(t *testing.T) {
	for _, w := range []uint64{10, MaxWeight} {
		p := New[int](Config{Retry: RetryConfig{Attempts: 4}})
		ts := []Target[int]{{ID: "x", MaxInFlight: 1, Weight: w}, {ID: "a", Weight: 5}, {ID: "b"}, {ID: "c"}}
		if err := p.Sync(ts); err != nil {
			t.Fatal(err)
		}
		held, err := p.Acquire("x")
		if err != nil {
			t.Fatal(err)
		}
		for mode := range 2 {
			if mode == 1 {
				held.Release(Neutral)
			}
			var got []string
			for range 7 {
				r := p.Request("")
				if mode == 1 {
					r.Refuse("x")
				}
				l, e := r.Next()
				if e != nil {
					t.Fatal(e)
				}
				got = append(got, l.Backend().ID())
				l.Release(Neutral)
			}
			if !slices.Equal(got, []string{"a", "a", "b", "a", "c", "a", "a"}) {
				t.Fatalf("w=%d mode=%d: %v", w, mode, got)
			}
		}
		if n := testing.AllocsPerRun(50, func() {
			r := p.Request("")
			r.Refuse("x")
			for range 3 {
				l, e := r.Next()
				if e != nil {
					t.Fatal(e)
				}
				l.Release(Success)
			}
		}); n != 0 {
			t.Fatal("restricted allocations", n)
		}
		p.Close()
	}
}

func TestLeastConnRetryAndFallback(t *testing.T) {
	p := newTestPool(t, Config{Balancer: LeastConn(), Fallback: FallbackAll, Retry: RetryConfig{Attempts: 4}}, "idle", "one", "two")
	var held []Lease[string]
	defer func() {
		for _, l := range held {
			l.Release(Success)
		}
	}()
	for _, id := range []string{"one", "two", "two"} {
		l, err := p.Acquire(id)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, l)
	}
	for _, down := range []bool{false, true} {
		if down {
			for _, id := range []string{"one", "two"} {
				b, _ := p.Backend(id)
				p.ReportCheck(b, HealthDown, CheckResult{})
			}
		}
		for range 20 {
			r := p.Request("key")
			for _, id := range []string{"idle", "one", "two"} {
				l, err := r.Next()
				if err != nil {
					t.Fatalf("want %s: %v", id, err)
				}
				if l.Backend().ID() != id {
					t.Fatalf("want %s, got %v", id, l.Backend())
				}
				l.Release(Neutral)
			}
		}
	}
}

func TestRestrictedSampling(t *testing.T) {
	for _, bal := range []Balancer{Random(), PowerOfTwo()} {
		p := New[int](Config{Balancer: bal, Retry: RetryConfig{Attempts: 2}})
		if err := p.Sync([]Target[int]{{ID: "skip", Weight: MaxWeight}, {ID: "light"}, {ID: "heavy", Weight: MaxWeight - 1}}); err != nil {
			t.Fatal(err)
		}
		r := p.Request("")
		r.Refuse("skip")
		tier := &p.view.Load().tiers[0]
		l, err := r.Next()
		if err != nil || l.Backend().ID() == "skip" {
			t.Fatal(err)
		}
		if _, ok := tier.picker.(*p2cPicker); ok && l.Backend().ID() != "heavy" {
			t.Fatal("lost projected load comparison")
		}
		first := l.Backend().ID()
		l.Release(Success)
		l, err = r.Next()
		if err != nil || l.Backend().ID() == first || l.Backend().ID() == "skip" {
			t.Fatal("did not choose remaining candidate", err)
		}
		l.Release(Success)
		p.Close()
	}
}
