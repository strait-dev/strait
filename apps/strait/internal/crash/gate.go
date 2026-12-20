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

	"strait/internal/publicid"
)

// Gate sits between a job and the stack's fake endpoint. It records every
// call when it arrives, before any effect, and can hold calls (Hold, Release)
// or fail them, so a test can kill or pause the process that made a call while
// the call is in flight. Calls it lets through go to the endpoint, so the
// endpoint ledger and the invariant checker stay the source of truth for
// effects; a Call in the gate's own ledger says whether the gate Forwarded,
// Abandoned, or Failed it.
type Gate struct {
	callLog
	hold

	server *httptest.Server
	target string
	client *http.Client

	failMu     sync.Mutex
	failStatus int
}

// NewGate starts a gate in front of the stack's endpoint. It closes with the
// stack.
func (s *Stack) NewGate() *Gate {
	g := &Gate{
		target: s.Endpoint.URL(),
		client: &http.Client{Timeout: 30 * time.Second},
	}
	g.server = httptest.NewServer(http.HandlerFunc(g.serve))
	s.addCloser(g.close)
	return g
}

// URL is the address a job dispatches to so its calls pass the gate.
func (g *Gate) URL() string { return g.server.URL + "/run" }

// Fail makes the gate answer 500 to every call from now on, before any
// effect, until Fail(false).
func (g *Gate) Fail(on bool) {
	status := 0
	if on {
		status = http.StatusInternalServerError
	}
	g.FailWith(status)
}

// FailWith is Fail with the status the gate answers. Zero lets calls through.
func (g *Gate) FailWith(status int) {
	g.failMu.Lock()
	defer g.failMu.Unlock()
	g.failStatus = status
}

// WaitAbandoned waits until the call at index i of Calls is marked abandoned,
// which happens once the gate sees its caller's connection close while it
// holds the call.
func (g *Gate) WaitAbandoned(ctx context.Context, i int) error {
	_, err := g.WaitFor(ctx, fmt.Sprintf("call %d abandoned", i), func(calls []Call) bool {
		return i < len(calls) && calls[i].Abandoned
	})
	return err
}

func (g *Gate) failingStatus() int {
	g.failMu.Lock()
	defer g.failMu.Unlock()
	return g.failStatus
}

func (g *Gate) close() {
	g.Release()
	g.server.Close()
}

func (g *Gate) serve(w http.ResponseWriter, r *http.Request) {
	attempt, _ := strconv.Atoi(r.Header.Get("X-Attempt"))
	i := g.begin(Call{Key: publicid.UUID(r.Header.Get(KeyHeader)), IdempotencyKey: r.Header.Get(IdempotencyHeader), Attempt: attempt, At: time.Now()})
	answered := func(fn func(*Call)) {
		g.update(i, func(c *Call) {
			fn(c)
			c.AnsweredAt = time.Now()
		})
	}
	// Reading the whole body first lets the server watch the connection, so
	// the request context ends when the caller dies while the call is held.
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes))
	if err != nil {
		answered(func(c *Call) { c.Status = http.StatusBadGateway })
		w.WriteHeader(http.StatusBadGateway)
		return
	}

	if !g.hold.wait(r.Context(), 0) {
		answered(func(c *Call) { c.Abandoned = true })
		return
	}
	if status := g.failingStatus(); status != 0 {
		answered(func(c *Call) { c.Failed, c.Status = true, status })
		w.WriteHeader(status)
		return
	}

	// The forward ignores the caller's context: once released, the call
	// reaches the endpoint even when the caller is paused or gone, which is
	// how a real endpoint applies an effect whose reply is never read.
	req, err := http.NewRequestWithContext(context.WithoutCancel(r.Context()), http.MethodPost, g.target, bytes.NewReader(body))
	if err != nil {
		answered(func(c *Call) { c.Status = http.StatusBadGateway })
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	req.Header = r.Header.Clone()
	resp, err := g.client.Do(req)
	if err != nil {
		answered(func(c *Call) { c.Status = http.StatusBadGateway })
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	reply, _ := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	answered(func(c *Call) { c.Forwarded, c.Status = true, resp.StatusCode })
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(reply)
}
