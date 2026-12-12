//go:build integration

package ratelimit_test

import (
	"context"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/ratelimit"
)

type roundTripCount struct{ n atomic.Int64 }

func (*roundTripCount) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) { return next(ctx, network, addr) }
}

func (c *roundTripCount) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		c.n.Add(1)
		return next(ctx, cmd)
	}
}

func (c *roundTripCount) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// uniqueKeys keeps the keys of one run apart from those of an earlier one,
// which Redis still holds.
func uniqueKeys() string {
	return "rl:test:" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"
}

func countingLimiter(tb testing.TB) (*ratelimit.RedisRateLimiter, *roundTripCount) {
	tb.Helper()
	client := redis.NewClient(testRedis.Options())
	tb.Cleanup(func() { _ = client.Close() })
	trips := &roundTripCount{}
	client.AddHook(trips)
	return ratelimit.NewRedisRateLimiter(client, true), trips
}

func TestIntegration_REST175_NodesSharingAKeyDoNotExceedItsLimit(t *testing.T) {
	t.Parallel()
	key := uniqueKeys() + "shared"
	var admitted, sent atomic.Int64
	var wg conc.WaitGroup
	var limiters []*ratelimit.RedisRateLimiter
	for range 3 {
		limiter, trips := countingLimiter(t)
		limiters = append(limiters, limiter)
		wg.Go(func() {
			var node conc.WaitGroup
			for range 8 {
				node.Go(func() {
					for range 200 {
						if limiter.AllowOrLocal(t.Context(), key, 2000, time.Minute).Allowed {
							admitted.Add(1)
						}
					}
				})
			}
			node.Wait()
			sent.Add(trips.n.Load())
		})
	}
	wg.Wait()
	// A node that sent its last request can still hold a slice of the limit while the
	// others are refused.
	for _, limiter := range limiters {
		for limiter.AllowOrLocal(t.Context(), key, 2000, time.Minute).Allowed {
			admitted.Add(1)
		}
	}

	assert.Equal(t, int64(2000), admitted.Load(), "REST-175: three nodes share one limit")
	assert.Less(t, sent.Load(), int64(500), "REST-175: round trips for 4800 requests")
}

// Redis keeps one expiry time for the whole life of a key, which is how a node
// tells that the window of its slice is still the open one.
func TestIntegration_REST185_RedisNamesTheWindowOfASlice(t *testing.T) {
	t.Parallel()
	const limit = 1000
	admin := redis.NewClient(testRedis.Options())
	t.Cleanup(func() { _ = admin.Close() })
	key := uniqueKeys() + "named"
	first, trips := countingLimiter(t)
	for range 300 {
		require.True(t, first.AllowOrLocal(t.Context(), key, limit, time.Minute).Allowed)
	}
	leased, err := admin.Get(t.Context(), key).Int()
	require.NoError(t, err)
	require.Greater(t, leased, 320, "the node holds a slice")

	// Poll slowly enough that the slice outlasts the confirmation.
	sent := trips.n.Load()
	require.Eventually(t, func() bool {
		return first.AllowOrLocal(t.Context(), key, limit, time.Minute).Allowed && trips.n.Load() > sent
	}, 10*time.Second, 200*time.Millisecond)
	after, err := admin.Get(t.Context(), key).Int()
	require.NoError(t, err)
	assert.Equal(t, leased, after, "REST-186: a confirmed slice counts nothing more")

	// The window ends early and the one that follows is used up.
	require.NoError(t, admin.Del(t.Context(), key).Err())
	require.NoError(t, admin.Set(t.Context(), key, limit, time.Minute).Err())
	assert.Eventually(t, func() bool {
		return !first.AllowOrLocal(t.Context(), key, limit, time.Minute).Allowed
	}, 3*time.Second, 200*time.Millisecond, "REST-185: the slice of the old window is dropped")
}

// BenchmarkGeneralRateLimit is the Redis cost of the project limit per request.
// "hot" is one key far below its limit. "to_the_limit" spends each key's whole
// limit of 1000 and moves on, so it includes every slice that shrinks near it.
// "small_limit" is a limit too small to be sliced.
func BenchmarkGeneralRateLimit(b *testing.B) {
	for _, c := range []struct {
		name          string
		limit, perKey int
	}{
		{name: "hot", limit: 1 << 30, perKey: 1 << 30},
		{name: "to_the_limit", limit: 1000, perKey: 1000},
		{name: "small_limit", limit: 10, perKey: 10},
	} {
		b.Run(c.name, func(b *testing.B) {
			limiter, trips := countingLimiter(b)
			prefix := uniqueKeys()
			n := 0
			b.ReportAllocs()
			for b.Loop() {
				if !limiter.AllowOrLocal(b.Context(), prefix+strconv.Itoa(n/c.perKey), c.limit, time.Minute).Allowed {
					b.Fatal("refused")
				}
				n++
			}
			b.ReportMetric(float64(trips.n.Load())/float64(b.N), "redis-roundtrips/op")
		})
	}
}
