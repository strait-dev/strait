//go:build integration || crash

package stack

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"
)

// Call is one request that reached a fake customer endpoint, a Gate, or a
// CallTap. Every adapter records the same type; the fields an adapter does not
// set stay zero.
type Call struct {
	// Key is the run ID the call carried (KeyHeader).
	Key string
	// IdempotencyKey is the engine's dedupe key (IdempotencyHeader).
	IdempotencyKey string
	Attempt        int
	// At is when the call arrived, on the test's clock.
	At time.Time
	// AnsweredAt is when the adapter answered, or saw the caller go away. It is
	// zero while the call is in flight.
	AnsweredAt time.Time
	// Status is the answer. It is 0 while the call is in flight and when the
	// caller went away first, as a killed process's call does.
	Status int
	// Effect is true when this call applied the side effect at an Endpoint.
	Effect bool
	// Forwarded is true when a Gate passed the call on to the endpoint, so the
	// endpoint ledger decided whether it was an effect.
	Forwarded bool
	// Abandoned is true when the caller went away while a Gate held the call,
	// so the call never reached the endpoint.
	Abandoned bool
	// Failed is true when a Gate answered 500 itself.
	Failed bool
	// Signed is true when the request carried the engine's HMAC signature
	// header (X-Strait-Signature), which it adds when the job has an endpoint
	// signing secret.
	Signed bool
}

// InFlight reports whether the call has no answer yet.
func (c Call) InFlight() bool { return c.AnsweredAt.IsZero() }

// ByKey groups calls by the key they carried, keeping arrival order.
func ByKey(calls []Call) map[string][]Call {
	out := make(map[string][]Call)
	for _, c := range calls {
		out[c.Key] = append(out[c.Key], c)
	}
	return out
}

// signal wakes every goroutine that waits on it. Its owner's mutex guards it,
// and a waiter reads wait under that mutex before it unlocks and blocks.
type signal struct{ ch chan struct{} }

func (s *signal) wait() <-chan struct{} {
	if s.ch == nil {
		s.ch = make(chan struct{})
	}
	return s.ch
}

func (s *signal) broadcast() {
	if s.ch != nil {
		close(s.ch)
		s.ch = nil
	}
}

// CallLog is the ledger every call recorder keeps, and the one wait primitive
// the tests use: block until a condition on the ledger holds, woken by each
// change instead of polling. The zero value is ready to use.
type CallLog struct {
	mu      sync.Mutex
	calls   []Call
	changed signal
}

// Calls returns a copy of every call so far, in arrival order.
func (l *CallLog) Calls() []Call {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.calls)
}

// CallsFor returns the calls that carried key, in arrival order.
func (l *CallLog) CallsFor(key string) []Call {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []Call
	for _, c := range l.calls {
		if c.Key == key {
			out = append(out, c)
		}
	}
	return out
}

// WaitFor blocks until done holds for the ledger, or ctx ends, and returns the
// ledger at that moment. done runs under the ledger's lock and must not call
// back into the recorder. what names the condition in the error.
func (l *CallLog) WaitFor(ctx context.Context, what string, done func([]Call) bool) ([]Call, error) {
	for {
		l.mu.Lock()
		ok := done(l.calls)
		calls := slices.Clone(l.calls)
		changed := l.changed.wait()
		l.mu.Unlock()
		if ok {
			return calls, nil
		}
		select {
		case <-ctx.Done():
			return calls, fmt.Errorf("wait for %s (%d calls so far): %w", what, len(calls), ctx.Err())
		case <-changed:
		}
	}
}

// WaitCalls blocks until at least n calls arrived and returns them.
func (l *CallLog) WaitCalls(ctx context.Context, n int) ([]Call, error) {
	return l.WaitFor(ctx, fmt.Sprintf("%d calls", n), func(calls []Call) bool { return len(calls) >= n })
}

// Begin records a call that just arrived and returns its index.
func (l *CallLog) Begin(c Call) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, c)
	l.changed.broadcast()
	return len(l.calls) - 1
}

// Update changes the call at index i and wakes every waiter.
func (l *CallLog) Update(i int, fn func(*Call)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	fn(&l.calls[i])
	l.changed.broadcast()
}

// Holder is the one hold primitive of the call recorders: while it holds, a call
// waits unanswered until Release, a change of what it holds, or until its caller
// goes away. The zero value holds nothing.
type Holder struct {
	mu      sync.Mutex
	on      bool
	from    int
	changed signal
}

// Hold makes every call, in flight or later, wait unanswered until Release or
// until its caller goes away.
func (h *Holder) Hold() { h.HoldFrom(0) }

// HoldFrom makes calls of attempt n or later wait, and answers the held calls
// of earlier attempts. Hold is HoldFrom(0).
func (h *Holder) HoldFrom(n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.on, h.from = true, n
	h.changed.broadcast()
}

// Release answers every held call and stops holding.
func (h *Holder) Release() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.on = false
	h.changed.broadcast()
}

// Await blocks while a call of this attempt is held. It returns false when ctx
// ends first, which is how a held call learns its caller went away.
func (h *Holder) Await(ctx context.Context, attempt int) bool {
	for {
		h.mu.Lock()
		held := h.on && attempt >= h.from
		changed := h.changed.wait()
		h.mu.Unlock()
		if !held {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-changed:
		}
	}
}
