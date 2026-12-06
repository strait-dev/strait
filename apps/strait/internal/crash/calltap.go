//go:build crash

package crash

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"sync"
	"time"
)

// CallTap sits in front of the stack's fake endpoint and records when each
// call starts and ends, so a test can kill or pause a process while one of
// its calls is in flight. The fake endpoint behind it still keeps the ledger.
// When the calling process dies mid-call, the tap cancels the forwarded call,
// and the endpoint drops a call it has not answered yet.
type CallTap struct {
	server *httptest.Server

	mu    sync.Mutex
	calls map[string][]TappedCall
}

// TappedCall is one call through the tap.
type TappedCall struct {
	Start time.Time
	// End is zero while the call is in flight.
	End time.Time
}

// NewCallTap starts a tap in front of the stack's fake endpoint and closes it
// on test cleanup.
func (s *Stack) NewCallTap() *CallTap {
	target, err := url.Parse(s.Endpoint.server.URL)
	if err != nil {
		s.tb.Fatalf("crash harness: parse endpoint url: %v", err)
	}
	t := &CallTap{calls: make(map[string][]TappedCall)}
	proxy := httputil.NewSingleHostReverseProxy(target)
	t.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get(KeyHeader)
		i := t.begin(key)
		defer t.end(key, i)
		proxy.ServeHTTP(w, r)
	}))
	s.tb.Cleanup(t.server.Close)
	return t
}

// URL is the address a job calls to go through the tap.
func (t *CallTap) URL() string { return t.server.URL + "/run" }

func (t *CallTap) begin(key string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.calls[key] = append(t.calls[key], TappedCall{Start: time.Now()})
	return len(t.calls[key]) - 1
}

func (t *CallTap) end(key string, i int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.calls[key][i].End = time.Now()
}

// Calls returns every call for key through the tap, in start order.
func (t *CallTap) Calls(key string) []TappedCall {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.calls[key])
}

// InFlight reports whether a call for key has started and not ended.
func (t *CallTap) InFlight(key string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, c := range t.calls[key] {
		if c.End.IsZero() {
			return true
		}
	}
	return false
}

// InFlightCount is how many calls are in flight across every key.
func (t *CallTap) InFlightCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := 0
	for _, calls := range t.calls {
		for _, c := range calls {
			if c.End.IsZero() {
				n++
			}
		}
	}
	return n
}

// WaitInFlight polls until a call for key is in flight.
func (t *CallTap) WaitInFlight(ctx context.Context, key string) error {
	for !t.InFlight(key) {
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for a call with key %s in flight: %w", key, ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	return nil
}

// FirstStartAfter returns when the first call for key started after at, and
// false when none did.
func (t *CallTap) FirstStartAfter(key string, at time.Time) (time.Time, bool) {
	for _, c := range t.Calls(key) {
		if c.Start.After(at) {
			return c.Start, true
		}
	}
	return time.Time{}, false
}
