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

func (s *gatedStore) ask(ctx context.Context, _ int) (int, int, time.Duration, error) {
	s.calls.Add(1)
	<-s.release
	if ctx.Err() != nil {
		return 0, 0, 0, ctx.Err()
	}
	return s.granted, 1000, time.Minute, s.err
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
	now := time.Unix(0, 0)
	l := newLeases(func() time.Time { return now })
	calls := 0
	// The reply takes 40s of the window's 60s to arrive.
	ask := func(context.Context, int) (int, int, time.Duration, error) {
		calls++
		now = now.Add(40 * time.Second)
		return 10, 0, time.Minute, nil
	}
	first, err := l.take(t.Context(), "key", 10, time.Minute, ask)
	require.NoError(t, err)
	require.True(t, first.Allowed)

	t.Run("REST-176 the slice is spent while its window lasts", func(t *testing.T) {
		result, err := l.take(t.Context(), "key", 10, time.Minute, ask)
		require.NoError(t, err)
		assert.True(t, result.Allowed)
		assert.Equal(t, 1, calls)
	})

	t.Run("REST-176 and not after it, even though the reply arrived late", func(t *testing.T) {
		now = time.Unix(60, 0)
		_, err := l.take(t.Context(), "key", 10, time.Minute, ask)
		require.NoError(t, err)
		assert.Equal(t, 2, calls)
	})
}

func TestREST179_RequestsOfAnEmptySliceShareOneCall(t *testing.T) {
	t.Parallel()

	t.Run("REST-179 twenty requests, one call", func(t *testing.T) {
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
	ask := func(context.Context, int) (int, int, time.Duration, error) { return 1, 100, time.Minute, nil }
	for i := range 100 {
		_, err := l.take(t.Context(), strconv.Itoa(i), 100, time.Minute, ask)
		require.NoError(t, err)
	}
	assert.LessOrEqual(t, len(l.keys), 10)
}
