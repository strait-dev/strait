package ratelimit

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// gatedStore answers a lease only when the test lets it.
type gatedStore struct {
	calls   atomic.Int64
	release chan struct{}
	granted int
	err     error
}

func (s *gatedStore) ask(ctx context.Context, _ int, _ int64) (leaseReply, error) {
	s.calls.Add(1)
	<-s.release
	if ctx.Err() != nil {
		return leaseReply{}, ctx.Err()
	}
	return leaseReply{granted: s.granted, left: 1000, ttl: time.Minute}, s.err
}

type outcomes struct {
	mu       sync.Mutex
	admitted int
	errs     []error
}

func (o *outcomes) take(ctx context.Context, l *leases, ask askFunc) {
	result, err := l.take(ctx, "key", 5000, time.Minute, ask)
	o.mu.Lock()
	defer o.mu.Unlock()
	if err != nil {
		o.errs = append(o.errs, err)
		return
	}
	if result.Allowed {
		o.admitted++
	}
}

func TestREST176_ASliceIsTimedFromBeforeItWasAsked(t *testing.T) {
	t.Parallel()
	const window = 600 * time.Millisecond
	// The reply takes 400ms of the window's 600ms to arrive.
	for name, c := range map[string]struct {
		next  time.Duration
		calls int
	}{
		"REST-176 the slice is spent while its window lasts":            {next: 400 * time.Millisecond, calls: 1},
		"REST-176 and not after it, even though the reply arrived late": {next: window, calls: 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			now := time.Unix(0, 0)
			l := newLeases(func() time.Time { return now })
			calls := 0
			ask := func(context.Context, int, int64) (leaseReply, error) {
				calls++
				now = now.Add(400 * time.Millisecond)
				return leaseReply{granted: 10, ttl: window, window: 1}, nil
			}
			first, err := l.take(t.Context(), "key", 10, window, ask)
			require.NoError(t, err)
			require.True(t, first.Allowed)

			now = time.Unix(0, 0).Add(c.next)
			result, err := l.take(t.Context(), "key", 10, window, ask)

			require.NoError(t, err)
			assert.True(t, result.Allowed)
			assert.Equal(t, c.calls, calls)
		})
	}
}

// A confirmation is not a new slice: it names the window held and does not make
// the next slice larger.
func TestREST186_AConfirmationAsksForTheWindowHeld(t *testing.T) {
	t.Parallel()
	now := time.Unix(0, 0)
	l := newLeases(func() time.Time { return now })
	type call struct {
		want    int
		holding int64
	}
	var calls []call
	ask := func(_ context.Context, want int, holding int64) (leaseReply, error) {
		calls = append(calls, call{want: want, holding: holding})
		if holding != 0 {
			return leaseReply{left: 100, ttl: time.Minute, window: holding, kept: true}, nil
		}
		return leaseReply{granted: want + 1, left: 100, ttl: time.Minute, window: 7}, nil
	}
	take := func() {
		result, err := l.take(t.Context(), "key", 200, time.Minute, ask)
		require.NoError(t, err)
		require.True(t, result.Allowed)
	}

	take() // leases 2 and spends 1
	now = now.Add(confirmEvery)
	take() // confirms, and spends the other
	take() // the slice is empty again

	assert.Equal(t, []call{{want: 1}, {want: 1, holding: 7}, {want: 2}}, calls)
}

func TestREST179_RequestsOfAnEmptySliceShareOneCall(t *testing.T) {
	t.Parallel()

	t.Run("REST-179 twenty requests, one call", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			l := newLeases(time.Now)
			store := &gatedStore{release: make(chan struct{}), granted: 20}
			var got outcomes
			var wg conc.WaitGroup
			for range 20 {
				wg.Go(func() { got.take(t.Context(), l, store.ask) })
			}
			synctest.Wait()
			assert.Equal(t, int64(1), store.calls.Load())
			close(store.release)
			wg.Wait()
			assert.Equal(t, 20, got.admitted)
			assert.Equal(t, int64(1), store.calls.Load())
		})
	})

	t.Run("REST-179 a failed call fails its waiters without a call each", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			l := newLeases(time.Now)
			store := &gatedStore{release: make(chan struct{}), err: errors.New("redis is away")}
			var got outcomes
			var wg conc.WaitGroup
			for range 20 {
				wg.Go(func() { got.take(t.Context(), l, store.ask) })
			}
			synctest.Wait()
			close(store.release)
			wg.Wait()
			assert.Len(t, got.errs, 20)
			assert.Equal(t, int64(1), store.calls.Load())
		})
	})

	t.Run("REST-179 a caller that leaves does not take the others with it", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			l := newLeases(time.Now)
			store := &gatedStore{release: make(chan struct{}), granted: 5}
			leaving, leave := context.WithCancel(t.Context())
			var first, rest outcomes
			var wg conc.WaitGroup
			wg.Go(func() { first.take(leaving, l, store.ask) })
			synctest.Wait()
			wg.Go(func() { rest.take(t.Context(), l, store.ask) })
			synctest.Wait()
			leave()
			close(store.release)
			wg.Wait()
			assert.Equal(t, 1, rest.admitted)
			assert.Empty(t, rest.errs)
		})
	})

	t.Run("REST-179 a waiter stops waiting when its request ends", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			l := newLeases(time.Now)
			store := &gatedStore{release: make(chan struct{}), granted: 5}
			leaving, leave := context.WithCancel(t.Context())
			var first, waiter outcomes
			var wg conc.WaitGroup
			wg.Go(func() { first.take(t.Context(), l, store.ask) })
			synctest.Wait()
			var left conc.WaitGroup
			left.Go(func() { waiter.take(leaving, l, store.ask) })
			synctest.Wait()
			leave()
			left.Wait()
			require.Len(t, waiter.errs, 1)
			require.ErrorIs(t, waiter.errs[0], context.Canceled)
			close(store.release)
			wg.Wait()
		})
	})
}

func TestREST165_TheNumberOfLeasesHeldIsBounded(t *testing.T) {
	t.Parallel()
	l := newLeases(time.Now)
	l.maxKeys = 10
	ask := func(context.Context, int, int64) (leaseReply, error) {
		return leaseReply{granted: 1, left: 100, ttl: time.Minute}, nil
	}
	for i := range 100 {
		_, err := l.take(t.Context(), strconv.Itoa(i), 100, time.Minute, ask)
		require.NoError(t, err)
	}
	assert.LessOrEqual(t, len(l.keys), 10)
}

func TestREST442_ACallThatPanicsFailsItsWaiters(t *testing.T) {
	t.Parallel()
	t.Run("REST-442 the waiters get an error and the key's next request asks again", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			l := newLeases(time.Now)
			release := make(chan struct{})
			var wg conc.WaitGroup
			wg.Go(func() {
				defer func() { assert.Equal(t, "boom", recover(), "the panic goes on to the caller") }()
				_, _ = l.take(t.Context(), "key", 5000, time.Minute, func(context.Context, int, int64) (leaseReply, error) {
					<-release
					panic("boom")
				})
			})
			synctest.Wait()

			waiting, stop := context.WithTimeout(t.Context(), time.Minute)
			defer stop()
			next := &gatedStore{release: make(chan struct{}), granted: 5}
			close(next.release)
			var waiters outcomes
			for range 5 {
				wg.Go(func() { waiters.take(waiting, l, next.ask) })
			}
			synctest.Wait()
			close(release)
			wg.Wait()

			require.Len(t, waiters.errs, 5)
			for _, err := range waiters.errs {
				require.ErrorIs(t, err, errAskPanicked)
			}

			after, stopAfter := context.WithTimeout(t.Context(), time.Minute)
			defer stopAfter()
			result, err := l.take(after, "key", 5000, time.Minute, next.ask)
			require.NoError(t, err)
			assert.True(t, result.Allowed)
		})
	})
}
