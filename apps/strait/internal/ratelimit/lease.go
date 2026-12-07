package ratelimit

import (
	"context"
	"sync"
	"time"
)

// maxSlice bounds how much of a window one node can hold and not use.
const maxSlice = 1000

// askFunc leases up to want requests of a key's window from the shared store.
// It returns what was granted, what is left for anyone, and how long the window
// still lasts.
type askFunc func(ctx context.Context, want int) (granted, left int, ttl time.Duration, err error)

// leases admits requests from slices of a window that the shared store already
// counted, so most requests need no round trip. It is the model in
// specs/ratelease: a slice is only spent while the window it came from lasts.
type leases struct {
	now     func() time.Time
	maxKeys int

	mu   sync.Mutex
	keys map[string]*lease
}

type lease struct {
	limit  int
	window time.Duration

	tokens int // counted for this node and not yet spent
	left   int // not leased to any node, as of the last refill
	want   int // size of the last refill
	// ends is never later than the end of the window in the store: it is
	// counted from before the refill was sent.
	ends    time.Time
	pending *refill
}

// refill is the one call that is fetching a key's next slice. Requests that find
// the slice empty wait for it instead of each making their own.
type refill struct {
	done chan struct{}
	err  error // set before done closes
}

func newLeases(now func() time.Time) *leases {
	return &leases{now: now, maxKeys: maxLocalKeys, keys: map[string]*lease{}}
}

// take admits or refuses one request of key. It returns an error when a slice
// was needed and could not be had; the caller then applies its failure policy.
func (l *leases) take(ctx context.Context, key string, limit int, window time.Duration, ask askFunc) (RateLimitResult, error) {
	for {
		l.mu.Lock()
		held := l.leaseLocked(key, limit, window)
		if result, decided := held.spendLocked(l.now()); decided {
			l.mu.Unlock()
			return result, nil
		}
		if pending := held.pending; pending != nil {
			l.mu.Unlock()
			select {
			case <-pending.done:
			case <-ctx.Done():
				return RateLimitResult{}, ctx.Err()
			}
			if pending.err != nil {
				return RateLimitResult{}, pending.err
			}
			continue
		}
		pending := &refill{done: make(chan struct{})}
		held.pending = pending
		held.want = min(max(held.want*2, 1), maxSlice)
		want := held.want
		l.mu.Unlock()

		return l.fetch(ctx, held, pending, want, ask)
	}
}

// fetch makes the refill that pending stands for and answers its own request
// from it.
func (l *leases) fetch(ctx context.Context, held *lease, pending *refill, want int, ask askFunc) (RateLimitResult, error) {
	sent := l.now()
	// Others wait on this call, so it does not end with the request that
	// happened to make it. The Redis adapter gives it its deadline.
	granted, left, ttl, err := ask(context.WithoutCancel(ctx), want)

	l.mu.Lock()
	defer l.mu.Unlock()
	defer close(pending.done)
	held.pending = nil
	pending.err = err
	if err != nil {
		return RateLimitResult{}, err
	}
	held.left = left
	held.ends = sent.Add(ttl)
	if granted <= 0 {
		held.tokens = 0
		return RateLimitResult{}, nil
	}
	// The store counted this request when it granted the slice.
	held.tokens = granted - 1
	return RateLimitResult{Allowed: true, Remaining: held.left + held.tokens}, nil
}

// leaseLocked returns the lease of key. A changed limit or window starts a new
// one, so a raised limit is not refused from an old answer.
func (l *leases) leaseLocked(key string, limit int, window time.Duration) *lease {
	if held, ok := l.keys[key]; ok && held.limit == limit && held.window == window {
		return held
	}
	now := l.now()
	makeRoom(l.keys, l.maxKeys, func(held *lease) bool { return !now.Before(held.ends) })
	held := &lease{limit: limit, window: window}
	l.keys[key] = held
	return held
}

// spendLocked answers from what the node already knows, if it can: a request of
// the slice, or the refusal of a window with nothing left to lease.
func (held *lease) spendLocked(now time.Time) (RateLimitResult, bool) {
	if !now.Before(held.ends) {
		if held.pending == nil {
			held.tokens, held.left, held.want = 0, 0, 0
		}
		return RateLimitResult{}, false
	}
	if held.tokens > 0 {
		held.tokens--
		return RateLimitResult{Allowed: true, Remaining: held.left + held.tokens}, true
	}
	return RateLimitResult{}, held.left == 0
}
