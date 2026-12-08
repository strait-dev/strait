package ratelimit

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// errRedisDown is what the hook below answers every command with.
var errRedisDown = errors.New("redis down")

// downHook fails every command at once, as an unreachable Redis would, without
// the dial backoff a real refused connection brings.
type downHook struct{}

func (downHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (downHook) ProcessHook(redis.ProcessHook) redis.ProcessHook {
	return func(context.Context, redis.Cmder) error { return errRedisDown }
}

func (downHook) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(context.Context, []redis.Cmder) error { return errRedisDown }
}

// deadRedisLimiter is a limiter whose Redis answers every command with an error.
func deadRedisLimiter(tb testing.TB) *AuthLimiter {
	tb.Helper()
	mr := miniredis.RunT(tb)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1})
	client.AddHook(downHook{})
	tb.Cleanup(func() { _ = client.Close() })
	return NewAuthLimiter(client, true)
}

// FAILOPEN-LOCKOUT-1: a Redis fault does not switch the lockout off.
func TestAuthLimiter_RedisDown_StillLocksOut(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("FAILOPEN-LOCKOUT-1 blocked at the first threshold", func(t *testing.T) {
		t.Parallel()
		limiter := deadRedisLimiter(t)
		for range 10 {
			limiter.RecordFailure(ctx, "203.0.113.7")
		}
		blocked, left := limiter.IsBlocked(ctx, "203.0.113.7")
		require.True(t, blocked, "ten failures must lock the address out while Redis is down")
		assert.InDelta(t, time.Minute.Seconds(), left.Seconds(), 5)
	})

	t.Run("FAILOPEN-LOCKOUT-2 not blocked below the threshold", func(t *testing.T) {
		t.Parallel()
		limiter := deadRedisLimiter(t)
		for range 9 {
			limiter.RecordFailure(ctx, "203.0.113.8")
		}
		blocked, _ := limiter.IsBlocked(ctx, "203.0.113.8")
		assert.False(t, blocked)
	})

	t.Run("FAILOPEN-LOCKOUT-3 scopes and addresses are separate", func(t *testing.T) {
		t.Parallel()
		limiter := deadRedisLimiter(t)
		for range 10 {
			limiter.RecordFailureScoped(ctx, "203.0.113.9", AuthScopeOIDC)
		}
		blocked, _ := limiter.IsBlockedScoped(ctx, "203.0.113.9", AuthScopeOIDC)
		assert.True(t, blocked)
		blocked, _ = limiter.IsBlockedScoped(ctx, "203.0.113.9", AuthScopeAPIKey)
		assert.False(t, blocked, "another scope is not locked")
		blocked, _ = limiter.IsBlockedScoped(ctx, "203.0.113.10", AuthScopeOIDC)
		assert.False(t, blocked, "another address is not locked")
	})

	t.Run("FAILOPEN-LOCKOUT-4 progressive levels apply", func(t *testing.T) {
		t.Parallel()
		limiter := deadRedisLimiter(t)
		for range 25 {
			limiter.RecordFailure(ctx, "203.0.113.11")
		}
		_, left := limiter.IsBlocked(ctx, "203.0.113.11")
		assert.InDelta(t, (5 * time.Minute).Seconds(), left.Seconds(), 5)
	})

	t.Run("FAILOPEN-LOCKOUT-5 reset lifts the local lockout", func(t *testing.T) {
		t.Parallel()
		limiter := deadRedisLimiter(t)
		for range 10 {
			limiter.RecordFailure(ctx, "203.0.113.12")
		}
		limiter.Reset(ctx, "203.0.113.12")
		blocked, _ := limiter.IsBlocked(ctx, "203.0.113.12")
		assert.False(t, blocked)
	})
}

// FAILOPEN-LOCKOUT-6: Redis comes back mid-run; the shared count is used again.
func TestAuthLimiter_RedisRecovers_UsesRedisAgain(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	limiter, mr := newTestAuthLimiter(t)

	for range 10 {
		limiter.RecordFailure(ctx, "203.0.113.20")
	}
	blocked, _ := limiter.IsBlocked(ctx, "203.0.113.20")
	require.True(t, blocked)

	mr.FlushAll()
	blocked, _ = limiter.IsBlocked(ctx, "203.0.113.20")
	assert.False(t, blocked, "with Redis answering, Redis is the source of truth, not the local state")
}

// FAILOPEN-LOCKOUT-7: the local state ends and stays bounded.
func TestAuthFallback_ExpiryAndBound(t *testing.T) {
	t.Parallel()

	t.Run("FAILOPEN-LOCKOUT-7 lockout ends and the window resets", func(t *testing.T) {
		t.Parallel()
		now := time.Unix(1_700_000_000, 0)
		f := newAuthFallback()
		f.now = func() time.Time { return now }

		for range 10 {
			f.record("k", 15*time.Minute)
		}
		f.block("k", time.Minute)
		assert.Positive(t, f.blockedFor("k"))

		now = now.Add(time.Minute + time.Second)
		assert.Zero(t, f.blockedFor("k"))

		now = now.Add(15 * time.Minute)
		assert.Equal(t, 1, f.record("k", 15*time.Minute), "a new window starts from one")
	})

	t.Run("FAILOPEN-LOCKOUT-8 new addresses cannot evict a lockout", func(t *testing.T) {
		t.Parallel()
		now := time.Unix(1_700_000_000, 0)
		f := newAuthFallback()
		f.now = func() time.Time { return now }

		f.record("victim", 15*time.Minute)
		f.block("victim", 15*time.Minute)
		for i := range maxAuthFallbackEntries + 100 {
			now = now.Add(time.Millisecond)
			f.record("spray-"+time.Duration(i).String(), 15*time.Minute)
		}
		assert.Positive(t, f.blockedFor("victim"), "the lockout survives a flood of new addresses")
		f.mu.Lock()
		size := len(f.entries)
		f.mu.Unlock()
		assert.LessOrEqual(t, size, maxAuthFallbackEntries)
	})
}

// BenchmarkAuthFallbackClearEmpty is the cost ResetScoped adds to every
// authenticated request while no lockout is held locally.
func BenchmarkAuthFallbackClearEmpty(b *testing.B) {
	f := newAuthFallback()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			f.clear("auth:fail:api_key:203.0.113.1")
		}
	})
}
