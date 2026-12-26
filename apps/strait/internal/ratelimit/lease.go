package ratelimit

import (
	"context"
	"errors"
	"sync"
	"time"
)

// maxSlice bounds how much of a window one node can hold and not use.
const maxSlice = 1000

// confirmEvery is how long a slice is spent before the node asks the shared
// store whether the slice's window is still open. A window can end early, when
// the store's clock jumps forward or it loses the key, and nothing else tells a
// node that.
const confirmEvery = time.Second

// askFunc leases up to want requests of a key's window from the shared store. A
// node that still holds a slice names its window in holding, and zero
// otherwise: while that window is the open one nothing more is leased.
type askFunc func(ctx context.Context, want int, holding int64) (leaseReply, error)

// errAskPanicked is what the requests waiting on a call get when it panics.
var errAskPanicked = errors.New("rate limit lease call panicked")

type leaseReply struct {
	granted int
	left    int           // not leased to any node
	ttl     time.Duration // how long the open window still lasts
	window  int64         // identifies the open window
	kept    bool          // the slice named in holding is of the open window
}

// leases admits requests from slices of a window that the shared store already
// counted, so most requests need no round trip. It is the model in
// specs/ratelease: a slice is only spent while the window it came from lasts,
// and for at most confirmEvery after the store last said it does.
type leases struct {
	now     func() time.Time
	maxKeys int

	mu   sync.Mutex
	keys map[string]*lease
}

type lease struct {
	limit  int
	window time.Duration

	tokens int   // counted for this node and not yet spent
	left   int   // not leased to any node, as of the last reply
	want   int   // size of the last refill
	holds  int64 // the window the tokens were counted in
	// ends and confirmed are counted from before the call was sent, so neither
	// is later than the store would have it. ends is the end of the window if
	// it does not end early; the tokens are spent only before confirmed.
	ends      time.Time
	confirmed time.Time
	pending   *refill
}

// refill is the one call in flight for a key, fetching its next slice or
// confirming the one held. Requests that cannot be answered without it wait for
// it instead of each making their own.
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
		var holding int64
		if held.tokens > 0 {
			holding = held.holds
		} else {
			held.want = min(max(held.want*2, 1), maxSlice)
		}
		want := held.want
		l.mu.Unlock()

		return l.fetch(ctx, held, pending, want, holding, ask)
	}
}

// fetch makes the call that pending stands for and answers its own request from
// it. Tokens held when the call fails stay unconfirmed, and so unspent. A call
// that panics fails its waiters too: left pending, it would hold every later
// request of the key until that request's own deadline.
func (l *leases) fetch(
	ctx context.Context, held *lease, pending *refill, want int, holding int64, ask askFunc,
) (result RateLimitResult, err error) {
	sent := l.now()
	var reply leaseReply
	err = errAskPanicked
	defer func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		defer close(pending.done)
		held.pending = nil
		pending.err = err
		if err != nil {
			// The size of a slice follows how fast slices run out. Calls that fail say nothing about that, and
			// slices that grew with them would take much of every window at once when the store is back.
			held.want = 0
			return
		}
		result = held.refillLocked(sent, reply)
	}()
	// Others wait on this call, so it does not end with the request that
	// happened to make it. The Redis adapter gives it its deadline.
	reply, err = ask(context.WithoutCancel(ctx), want, holding)
	return RateLimitResult{}, err
}

// refillLocked takes over the slice of a reply to a call sent at sent, and
// answers the request that made the call.
func (held *lease) refillLocked(sent time.Time, reply leaseReply) RateLimitResult {
	held.left = reply.left
	held.ends = sent.Add(reply.ttl)
	held.confirmed = sent.Add(confirmEvery)
	if reply.kept {
		// This request takes one of the tokens the call confirmed.
		held.tokens--
		return RateLimitResult{Allowed: true, Remaining: held.left + held.tokens}
	}
	held.holds = reply.window
	if reply.granted <= 0 {
		held.tokens = 0
		return RateLimitResult{}
	}
	// The store counted this request when it granted the slice.
	held.tokens = reply.granted - 1
	return RateLimitResult{Allowed: true, Remaining: held.left + held.tokens}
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
// a confirmed slice, or the refusal of a window with nothing left to lease.
func (held *lease) spendLocked(now time.Time) (RateLimitResult, bool) {
	if !now.Before(held.ends) {
		if held.pending == nil {
			held.tokens, held.left, held.want = 0, 0, 0
		}
		return RateLimitResult{}, false
	}
	if held.tokens > 0 {
		if !now.Before(held.confirmed) {
			return RateLimitResult{}, false
		}
		held.tokens--
		return RateLimitResult{Allowed: true, Remaining: held.left + held.tokens}, true
	}
	return RateLimitResult{}, held.left == 0
}
