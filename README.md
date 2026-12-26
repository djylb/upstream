# upstream

**Pick a healthy backend for every connection or request, and move on to another
one when it fails.**

Use it when you write a program that stands in front of several servers:

- a TCP proxy or tunnel that spreads connections over a few backends;
- a reverse proxy or `http.Client` whose requests should survive the restart of
  one server;
- a setup with a main and a spare server, where the spare takes over by itself.

It is not a proxy to install and run, and it does not find servers: you give it
the list and update it. For a single backend, or several behind one DNS name
where a failed dial may just be an error, `net.Dialer` is enough.

What it adds to a slice of addresses and a counter:

- **Health from two sides.** Checks in the background, and the failures of real
  traffic. A backend that fails is left out and comes back after a trial.
- **Retries that cannot run away.** Another backend each time, up to a number of
  attempts, and with a budget for all requests together.
- **The usual ways to balance:** round-robin, weighted, random, least
  connections, two random choices, and hashing that keeps a client on its
  server.
- **Tiers and caps.** Spare servers, a maximum of requests per backend, and a
  preference for the cheaper ones.
- **Leaving gracefully.** A drained backend gets nothing new and finishes what
  it has.
- **Changes while running.** The list and nearly every setting, without
  disturbing requests in progress.

```sh
go get github.com/djylb/upstream
```

Requires Go 1.26. The only dependency is a small clock package,
[timeshim](https://github.com/djylb/timeshim).

## A TCP relay

```go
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
```

The dialer is `&upnet.Dialer[string]{Pool: pool}`.

## HTTP

`uphttp.RoundTripper` does the same for requests. Use it as the transport of an
`http.Client` or `httputil.ReverseProxy`.

```go
func newClient(pool *upstream.Pool[string], cache *uphttp.TransportCache[string]) *http.Client {
	return &http.Client{Transport: &uphttp.RoundTripper[string]{
		Pool:      pool,
		Transport: func(b *upstream.Backend[string]) http.RoundTripper { return cache.Get(b.ID()) },
		Key: func(r *http.Request) string { // with ConsistentHash: one session, one backend
			if c, err := r.Cookie("session"); err == nil {
				return c.Value
			}
			return ""
		},
	}}
}
```

## Packages

| You want | Package |
| --- | --- |
| to pick backends, for any protocol | `upstream` |
| to dial them | `upstream/upnet` |
| to send HTTP requests to them, or check them by HTTP | `upstream/uphttp` |
| to check them in the background, also without a pool | `upstream/health` |

## Good to know

- `Pick` returns a lease. Release it exactly once, or the backend counts as busy
  forever. `Do`, `upnet` and `uphttp` do it for you.
- Background checks start with `health.Watch`. Until its first check, a backend
  takes traffic. The default check connects by TCP and sends nothing; UDP
  backends need a check of your own.
- With every backend down, picks fail with `ErrUnavailable`. `Config.Fallback`
  lets them use the unhealthy ones instead.
- Keep the ID of a backend when its address changes: health and counters
  follow the ID.
- `uphttp` repeats a request only when that is safe: an idempotent method with
  a body it can send again, or no connection was made.

See the [API reference](https://pkg.go.dev/github.com/djylb/upstream) for the
rest.

## License

[Apache-2.0](LICENSE)
