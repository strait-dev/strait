//go:build integration

package ratelimit_test

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/ratelimit"
)

// tripCount counts commands and pipelines, one per round trip, once the
// connection is open.
type tripCount struct{ n atomic.Int64 }

func (*tripCount) DialHook(next redis.DialHook) redis.DialHook { return next }

func (c *tripCount) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if !isConnectionSetup(cmd.Name()) {
			c.n.Add(1)
		}
		return next(ctx, cmd)
	}
}

func (c *tripCount) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if len(cmds) > 0 && !isConnectionSetup(cmds[0].Name()) {
			c.n.Add(1)
		}
		return next(ctx, cmds)
	}
}

// isConnectionSetup is a command a new connection sends before the first one the
// caller asked for.
func isConnectionSetup(name string) bool {
	switch name {
	case "hello", "client", "auth", "select":
		return true
	}
	return false
}

func realLimiter(tb testing.TB) (*ratelimit.AuthLimiter, *tripCount) {
	tb.Helper()
	client := redis.NewClient(testRedis.Options())
	trips := &tripCount{}
	client.AddHook(trips)
	tb.Cleanup(func() { _ = client.Close() })
	require.NoError(tb, client.Ping(context.Background()).Err())
	trips.n.Store(0)
	return ratelimit.NewAuthLimiter(client, true), trips
}

// BenchmarkAuthLockoutAuthenticated is the Redis cost of the lockout for a
// request whose key is right and whose address has no failures, against a real
// Redis. "before" is the lockout as it ran: PTTL, then DEL after the key. "after"
// reads the failure counter with the PTTL and sends no DEL.
func BenchmarkAuthLockoutAuthenticated(b *testing.B) {
	ctx := context.Background()
	for _, variant := range []string{"before", "after"} {
		b.Run("variant="+variant, func(b *testing.B) {
			limiter, trips := realLimiter(b)
			const ip, scope = "198.51.100.77", ratelimit.AuthScopeAPIKey
			b.ReportAllocs()
			for b.Loop() {
				if variant == "before" {
					if blocked, _ := limiter.IsBlockedScoped(ctx, ip, scope); blocked {
						b.Fatal("blocked")
					}
					limiter.ResetScoped(ctx, ip, scope)
					continue
				}
				check := limiter.CheckScoped(ctx, ip, scope)
				if check.Blocked {
					b.Fatal("blocked")
				}
				limiter.SucceedScoped(ctx, ip, scope, check)
			}
			b.ReportMetric(float64(trips.n.Load())/float64(b.N), "redis-roundtrips/op")
		})
	}
}

// AUTHHOT-15: against a real Redis a clean address costs one round trip, and an
// address with failures is cleared by its success.
func TestAuthLimiter_CheckSucceed_RealRedis(t *testing.T) {
	ctx := context.Background()
	limiter, trips := realLimiter(t)
	ip := "ip-" + strconv.FormatInt(time.Now().UnixNano(), 36)

	t.Run("AUTHHOT-15 a clean address costs one round trip", func(t *testing.T) {
		check := limiter.CheckScoped(ctx, ip, ratelimit.AuthScopeAPIKey)
		limiter.SucceedScoped(ctx, ip, ratelimit.AuthScopeAPIKey, check)

		assert.False(t, check.Blocked)
		assert.EqualValues(t, 1, trips.n.Load())
	})

	t.Run("AUTHHOT-16 failures are cleared by the next success", func(t *testing.T) {
		for range 3 {
			limiter.RecordFailureScoped(ctx, ip, ratelimit.AuthScopeAPIKey)
		}
		check := limiter.CheckScoped(ctx, ip, ratelimit.AuthScopeAPIKey)
		limiter.SucceedScoped(ctx, ip, ratelimit.AuthScopeAPIKey, check)

		again := limiter.CheckScoped(ctx, ip, ratelimit.AuthScopeAPIKey)
		trips.n.Store(0)
		limiter.SucceedScoped(ctx, ip, ratelimit.AuthScopeAPIKey, again)
		assert.EqualValues(t, 0, trips.n.Load(), "nothing is left to clear")
	})
}
