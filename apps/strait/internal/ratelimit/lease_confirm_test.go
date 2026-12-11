package ratelimit

import (
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sharedClock moves the nodes' clock and Redis together. miniredis reports a
// key's expiry as its own time plus the TTL, so both have to advance for one
// key to keep one expiry, as it does in Redis.
type sharedClock struct {
	mu     sync.Mutex
	now    time.Time
	server *miniredis.Miniredis
}

func newSharedClock(server *miniredis.Miniredis) *sharedClock {
	c := &sharedClock{now: time.Now(), server: server}
	server.SetTime(c.now)
	return c
}

func (c *sharedClock) read() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *sharedClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	c.server.SetTime(c.now)
	c.server.FastForward(d)
}

func (c *sharedClock) node(tb testing.TB) (*RedisRateLimiter, *commandLog) {
	tb.Helper()
	limiter, log := leaseNode(tb, c.server)
	limiter.leased.now = c.read
	return limiter, log
}

func spend(tb testing.TB, limiter *RedisRateLimiter, key string, limit, requests int) {
	tb.Helper()
	for range requests {
		require.True(tb, limiter.AllowOrLocal(tb.Context(), key, limit, time.Minute).Allowed)
	}
}

// A Redis clock that jumps forward ends a window early, and a node cannot see
// that without asking. It asks before it spends a slice for much longer.
func TestREST185_ASliceOfAWindowThatEndedEarlyIsNotSpent(t *testing.T) {
	t.Parallel()
	const key, limit = "rl:project:jump", 1000
	server := miniredis.RunT(t)
	clock := newSharedClock(server)
	first, _ := clock.node(t)
	second, _ := clock.node(t)
	spend(t, first, key, limit, 300)
	require.Greater(t, counted(t, server, key), 300, "the node holds a slice")

	// What the jump does to the key; the second node then uses up the window
	// that follows, which expires later than the first would have.
	clock.advance(time.Millisecond)
	server.Del(key)
	spend(t, second, key, limit, limit)
	clock.advance(confirmEvery)

	t.Run("REST-185 the old slice is dropped and the new window refuses", func(t *testing.T) {
		t.Parallel()

		result := first.AllowOrLocal(t.Context(), key, limit, time.Minute)
		assert.False(t, result.Allowed)
		assert.Equal(t, limit, counted(t, server, key))
	})
}

func TestREST186_AConfirmedSliceCountsNothingMore(t *testing.T) {
	t.Parallel()
	const key, limit = "rl:project:confirm", 1000
	holding := func(t *testing.T) (*sharedClock, *RedisRateLimiter, *commandLog) {
		t.Helper()
		clock := newSharedClock(miniredis.RunT(t))
		limiter, log := clock.node(t)
		spend(t, limiter, key, limit, 300)
		require.Greater(t, counted(t, clock.server, key), 300, "the node holds a slice")
		return clock, limiter, log
	}

	t.Run("REST-186 one call confirms the window and the slice is kept", func(t *testing.T) {
		t.Parallel()
		clock, limiter, log := holding(t)
		leased := counted(t, clock.server, key)
		clock.advance(confirmEvery)
		before := len(log.sent())

		result := limiter.AllowOrLocal(t.Context(), key, limit, time.Minute)

		require.True(t, result.Allowed)
		assert.Equal(t, limit-301, result.Remaining)
		assert.Equal(t, leased, counted(t, clock.server, key))
		assert.Len(t, log.sent(), before+1)
	})

	t.Run("REST-186 no call within the interval", func(t *testing.T) {
		t.Parallel()
		clock, limiter, log := holding(t)
		before := len(log.sent())
		clock.advance(confirmEvery - time.Millisecond)

		spend(t, limiter, key, limit, 5)

		assert.Len(t, log.sent(), before)
	})
}

func TestREST187_ASliceThatCannotBeConfirmedIsNotSpent(t *testing.T) {
	t.Parallel()
	const key, limit = "rl:project:unconfirmed", 1000
	server := miniredis.RunT(t)
	clock := newSharedClock(server)
	limiter, _ := clock.node(t)
	spend(t, limiter, key, limit, 300)
	require.Greater(t, counted(t, server, key), 300, "the node holds a slice")
	clock.advance(confirmEvery)
	server.Close()

	t.Run("REST-187 the node counts on its own, as with no slice", func(t *testing.T) {
		t.Parallel()

		result := limiter.AllowOrLocal(t.Context(), key, limit, time.Minute)
		require.True(t, result.Allowed)
		assert.Equal(t, limit-1, result.Remaining)
	})
}
