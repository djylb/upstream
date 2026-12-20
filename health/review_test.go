package health

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/djylb/upstream/internal/dialresult"
)

func TestReviewTCPRejectsTypedNilConnection(t *testing.T) {
	probe := TCP(TCPOptions{Dial: func(context.Context, string, string) (net.Conn, error) {
		var conn *net.TCPConn
		return conn, nil
	}})
	defer func() {
		if v := recover(); v != nil {
			t.Errorf("TCP probe panicked for missing connection: %v", v)
		}
	}()
	if _, err := probe(context.Background(), Target{Address: "unused"}); !errors.Is(err, dialresult.ErrNoConn) {
		t.Fatalf("error = %v, want missing connection", err)
	}
}
