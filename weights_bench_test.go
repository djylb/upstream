package upstream

import (
	"strconv"
	"testing"
)

func BenchmarkWeights(b *testing.B) {
	for _, n := range []int{16, 4096} {
		for _, name := range []string{"equal", "mixed", "long", "parallel", "distinct", "distinct-parallel", "least", "loaded", "random", "hrw"} {
			b.Run(name+"/"+strconv.Itoa(n), func(b *testing.B) {
				var bal Balancer
				switch name {
				case "least", "loaded":
					bal = LeastConn()
				case "random":
					bal = Random()
				case "hrw":
					bal = Rendezvous(RendezvousConfig{})
				}
				p := New[int](Config{Balancer: bal})
				defer p.Close()
				ts := make([]Target[int], n)
				for i := range ts {
					w := i%4 + 1
					switch name {
					case "equal":
						w = 1
					case "distinct", "distinct-parallel":
						w = i + 1000003
					case "long", "parallel":
						w += 1000003
					}
					ts[i] = Target[int]{ID: strconv.Itoa(i), Weight: u64(w)}
				}
				if err := p.Sync(ts); err != nil {
					b.Fatal(err)
				}
				if name == "loaded" {
					var held []Lease[int]
					defer func() {
						for _, l := range held {
							l.Release(Neutral)
						}
					}()
					for i := range ts {
						l, err := p.Acquire(ts[i].ID)
						if err != nil {
							b.Fatal(err)
						}
						held = append(held, l)
					}
				}
				pick := func() {
					l, err := p.Pick()
					if err != nil {
						panic(err)
					}
					l.Release(Success)
				}
				b.ReportAllocs()
				if name == "parallel" || name == "distinct-parallel" {
					b.ResetTimer()
					b.RunParallel(func(pb *testing.PB) {
						for pb.Next() {
							pick()
						}
					})
					return
				}
				for b.Loop() {
					pick()
				}
			})
		}
	}
}
