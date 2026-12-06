//go:build crash

package crash

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"time"
)

// Arrival is one call that reached a gate.
type Arrival struct {
	Key     string
	Attempt int
	At      time.Time
	// Forwarded is true when the gate passed the call on to the endpoint, so
	// the endpoint ledger decided whether it was an effect.
	Forwarded bool
	// Abandoned is true when the caller went away while the gate held the
	// call, so the call never reached the endpoint.
	Abandoned bool
	// Failed is true when the gate answered 500 itself.
	Failed bool
}

// Gate sits between a job and the stack's fake endpoint. It records every
// call when it arrives, before any effect, and can hold calls or fail them, so
// a test can kill or pause the process that made a call while the call is in
// flight. Calls it lets through go to the endpoint, so the endpoint ledger and
// the invariant checker stay the source of truth for effects.
type Gate struct {
	server *httptest.Server
	target string
	client *http.Client

	mu       sync.Mutex
	arrivals []Arrival
	held     bool
	release  chan struct{}
	failing  bool
	notify   chan struct{}
}

// NewGate starts a gate in front of the stack's endpoint. It closes with the
// stack.
func (s *Stack) NewGate() *Gate {
	g := &Gate{
		target:  s.Endpoint.URL(),
		client:  &http.Client{Timeout: 30 * time.Second},
		release: make(chan struct{}),
		notify:  make(chan struct{}),
	}
	g.server = httptest.NewServer(http.HandlerFunc(g.serve))
	s.tb.Cleanup(g.close)
	return g
}

// URL is the address a job dispatches to so its calls pass the gate.
func (g *Gate) URL() string { return g.server.URL + "/run" }

// Hold makes every call that arrives from now on wait until Release, or until
// its caller goes away.
func (g *Gate) Hold() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.held {
		g.held = true
		g.release = make(chan struct{})
	}
}

// Release lets every held call through and stops holding new ones.
func (g *Gate) Release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.held {
		g.held = false
		close(g.release)
	}
}

// Fail makes the gate answer 500 to every call from now on, before any
// effect, until Fail(false).
func (g *Gate) Fail(on bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.failing = on
}

// Arrivals returns a copy of every call the gate saw, in arrival order.
func (g *Gate) Arrivals() []Arrival {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]Arrival, len(g.arrivals))
	copy(out, g.arrivals)
	return out
}

// WaitArrivals waits until at least n calls arrived and returns them.
func (g *Gate) WaitArrivals(ctx context.Context, n int) ([]Arrival, error) {
	for {
		g.mu.Lock()
		got := len(g.arrivals)
		notify := g.notify
		g.mu.Unlock()
		if got >= n {
			return g.Arrivals(), nil
		}
		select {
		case <-ctx.Done():
			return g.Arrivals(), fmt.Errorf("gate: %d of %d calls arrived: %w", got, n, ctx.Err())
		case <-notify:
		}
	}
}

// WaitAbandoned waits until the call at index i of Arrivals is marked
// abandoned, which happens once the gate sees its caller's connection close
// while it holds the call.
func (g *Gate) WaitAbandoned(ctx context.Context, i int) error {
	for {
		if a := g.Arrivals(); i < len(a) && a[i].Abandoned {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("gate: call %d was not abandoned: %w", i, ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (g *Gate) close() {
	g.Release()
	g.server.Close()
}

// record appends an arrival and wakes every WaitArrivals.
func (g *Gate) record(a Arrival) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.arrivals = append(g.arrivals, a)
	close(g.notify)
	g.notify = make(chan struct{})
	return len(g.arrivals) - 1
}

func (g *Gate) update(i int, fn func(*Arrival)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	fn(&g.arrivals[i])
}

func (g *Gate) serve(w http.ResponseWriter, r *http.Request) {
	attempt, _ := strconv.Atoi(r.Header.Get("X-Attempt"))
	i := g.record(Arrival{Key: r.Header.Get(KeyHeader), Attempt: attempt, At: time.Now()})
	// Reading the whole body first lets the server watch the connection, so
	// the request context ends when the caller dies while the call is held.
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}

	g.mu.Lock()
	held, release, failing := g.held, g.release, g.failing
	g.mu.Unlock()
	if held {
		select {
		case <-r.Context().Done():
			g.update(i, func(a *Arrival) { a.Abandoned = true })
			return
		case <-release:
		}
	}
	if failing {
		g.update(i, func(a *Arrival) { a.Failed = true })
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	// The forward ignores the caller's context: once released, the call
	// reaches the endpoint even when the caller is paused or gone, which is
	// how a real endpoint applies an effect whose reply is never read.
	req, err := http.NewRequestWithContext(context.WithoutCancel(r.Context()), http.MethodPost, g.target, bytes.NewReader(body))
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	req.Header = r.Header.Clone()
	resp, err := g.client.Do(req)
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	g.update(i, func(a *Arrival) { a.Forwarded = true })
	reply, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(reply)
}
