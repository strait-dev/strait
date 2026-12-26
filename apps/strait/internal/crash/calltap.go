//go:build crash

package crash

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"time"

	"strait/internal/publicid"
)

// CallTap sits in front of the stack's fake endpoint and records when each
// call starts and ends, so a test can kill or pause a process while one of
// its calls is in flight. The fake endpoint behind it still keeps the effect
// ledger. When the calling process dies mid-call, the tap cancels the
// forwarded call, and the endpoint drops a call it has not answered yet.
type CallTap struct {
	callLog

	server *httptest.Server
}

// NewCallTap starts a tap in front of the stack's fake endpoint and closes it
// with the stack.
func (s *Stack) NewCallTap() *CallTap {
	target, err := url.Parse(s.Endpoint.ServerURL())
	if err != nil {
		s.TB().Fatalf("crash harness: parse endpoint url: %v", err)
	}
	t := &CallTap{}
	proxy := httputil.NewSingleHostReverseProxy(target)
	t.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := t.Begin(Call{Key: publicid.UUID(r.Header.Get(KeyHeader)), IdempotencyKey: r.Header.Get(IdempotencyHeader), At: time.Now()})
		defer t.Update(i, func(c *Call) { c.AnsweredAt = time.Now() })
		proxy.ServeHTTP(w, r)
	}))
	s.addCloser(t.server.Close)
	return t
}

// URL is the address a job calls to go through the tap.
func (t *CallTap) URL() string { return t.server.URL + "/run" }

// InFlight reports whether a call for key has started and not ended.
func (t *CallTap) InFlight(key string) bool {
	for _, c := range t.CallsFor(key) {
		if c.InFlight() {
			return true
		}
	}
	return false
}

// InFlightCount is how many calls are in flight across every key.
func (t *CallTap) InFlightCount() int {
	n := 0
	for _, c := range t.Calls() {
		if c.InFlight() {
			n++
		}
	}
	return n
}

// WaitInFlight blocks until a call for key is in flight.
func (t *CallTap) WaitInFlight(ctx context.Context, key string) error {
	_, err := t.WaitFor(ctx, fmt.Sprintf("a call with key %s in flight", key), func(calls []Call) bool {
		for _, c := range calls {
			if c.Key == key && c.InFlight() {
				return true
			}
		}
		return false
	})
	return err
}

// FirstStartAfter returns when the first call for key started after at, and
// false when none did.
func (t *CallTap) FirstStartAfter(key string, at time.Time) (time.Time, bool) {
	for _, c := range t.CallsFor(key) {
		if c.At.After(at) {
			return c.At, true
		}
	}
	return time.Time{}, false
}
