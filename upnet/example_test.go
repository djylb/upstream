package upnet_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/djylb/upstream"
	"github.com/djylb/upstream/upnet"
)

func newPool() (*upstream.Pool[string], error) {
	pool := upstream.New[string](upstream.Config{
		Balancer: upstream.LeastConn(),
		Outlier:  upstream.OutlierConfig{ConsecutiveFailures: 3},
		Retry:    upstream.RetryConfig{Attempts: 3},
	})
	err := pool.Sync([]upstream.Target[string]{
		{ID: "a", Value: "192.0.2.1:9000"},
		{ID: "b", Value: "192.0.2.2:9000"},
		{ID: "spare", Value: "192.0.2.3:9000", Priority: 1}, // while a and b are down
	})
	return pool, err
}

func relay(ctx context.Context, client net.Conn, dialer *upnet.Dialer[string]) {
	defer func() { _ = client.Close() }()
	backend, err := dialer.Dial(ctx) // tries another one if a dial fails
	if err != nil {
		return
	}
	defer func() { _ = backend.Close() }() // the backend has one connection less
	go func() {
		_, _ = io.Copy(backend, client)
		_ = backend.CloseWrite()
	}()
	_, _ = io.Copy(client, backend)
}

// A TCP relay picks the backend with the fewest open connections for each
// client and fails over to another one when a dial fails.
func ExampleDialer() {
	pool, err := newPool()
	if err != nil {
		panic(err)
	}
	defer pool.Close()
	dialer := &upnet.Dialer[string]{
		Pool:        pool,
		DialContext: (&net.Dialer{Timeout: 3 * time.Second}).DialContext,
	}
	serve := func(ln net.Listener) error {
		for {
			client, err := ln.Accept()
			if err != nil {
				return err
			}
			go relay(context.Background(), client, dialer)
		}
	}
	_ = serve
	fmt.Println(pool.Available())
	// Output: 3
}
