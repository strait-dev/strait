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
	for range 3 {
		limiter, trips := countingLimiter(t)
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

	assert.Equal(t, int64(2000), admitted.Load(), "REST-175: three nodes share one limit")
	assert.Less(t, sent.Load(), int64(500), "REST-175: round trips for 4800 requests")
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
