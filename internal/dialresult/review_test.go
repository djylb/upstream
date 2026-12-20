package dialresult

import (
	"errors"
	"fmt"
	"net"
	"testing"
)

func TestReviewCheckTypedNil(t *testing.T) {
	var missing *net.TCPConn
	failed := errors.New("dial stopped")
	for _, dialErr := range []error{nil, failed} {
		t.Run(fmt.Sprint(dialErr), func(t *testing.T) {
			defer func() {
				if v := recover(); v != nil {
					t.Errorf("typed nil result panicked: %v", v)
				}
			}()
			want := dialErr
			if want == nil {
				want = ErrNoConn
			}
			if c, err := Check(missing, dialErr); c != nil || !errors.Is(err, want) {
				t.Fatalf("typed nil result: conn=%v, error=%v; want nil, %v", c, err, want)
			}
		})
	}
}

func BenchmarkReviewCheckConnection(b *testing.B) {
	var c net.Conn = new(net.TCPConn)
	b.ReportAllocs()
	for b.Loop() {
		if got, err := Check(c, nil); got != c || err != nil {
			b.Fatal("unexpected dial result")
		}
	}
}
