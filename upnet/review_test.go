package upnet

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/djylb/upstream"
	"github.com/djylb/upstream/internal/dialresult"
)

func TestReviewTypedNilDialDoesNotLeaseConnection(t *testing.T) {
	p := newPool(t, upstream.Config{}, upstream.Target[string]{ID: "one", Value: "unused"})
	d := Dialer[string]{Pool: p, DialContext: func(context.Context, string, string) (net.Conn, error) {
		var conn *net.TCPConn
		return conn, nil
	}}
	conn, err := d.Dial(context.Background())
	if conn != nil {
		func() {
			// The original implementation hands back a typed nil TCPConn.
			// Its Close panics, but the wrapper's deferred lease release runs.
			defer func() { _ = recover() }()
			_ = conn.Close()
		}()
		t.Fatal("dial returned a wrapper for a missing connection")
	}
	if !errors.Is(err, dialresult.ErrNoConn) {
		t.Fatalf("error = %v, want missing connection", err)
	}
	if got := p.Status()[0].InFlight; got != 0 {
		t.Fatalf("in-flight leases = %d, want zero", got)
	}
}
