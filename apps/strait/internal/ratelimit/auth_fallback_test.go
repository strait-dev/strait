package ratelimit

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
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

// switchHook fails every command while down is set, and passes them on otherwise.
type switchHook struct{ down *atomic.Bool }

func (switchHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h switchHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if h.down.Load() {
			return errRedisDown
		}
		return next(ctx, cmd)
	}
}

func (h switchHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if h.down.Load() {
			return errRedisDown
		}
		return next(ctx, cmds)
	}
}

// replica is a limiter on a Redis that the test can take away, on a clock it moves.
type replica struct {
	*AuthLimiter

	down *atomic.Bool
	now  *atomic.Int64
}

func newReplica(tb testing.TB, mr *miniredis.Miniredis) replica {
	tb.Helper()
	down := &atomic.Bool{}
	client := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1})
	client.AddHook(switchHook{down: down})
	tb.Cleanup(func() { _ = client.Close() })
	limiter := NewAuthLimiter(client, true)
	now := &atomic.Int64{}
	now.Store(time.Unix(1_700_000_000, 0).UnixNano())
	limiter.fallback.now = func() time.Time { return time.Unix(0, now.Load()) }
	limiter.mergeNow = limiter.fallback.now
	return replica{AuthLimiter: limiter, down: down, now: now}
}

func (r replica) advance(d time.Duration) { r.now.Add(int64(d)) }

// outage records n failures for ip while Redis is away.
func (r replica) outage(ctx context.Context, ip string, n int) {
	r.down.Store(true)
	for range n {
		r.RecordFailure(ctx, ip)
	}
	r.down.Store(false)
}

// FAILOPEN-LOCKOUT-13: a lockout set during an outage holds on every replica
// once Redis is back.
func TestAuthLimiter_MergesIntoRedisOnRecovery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const ip = "203.0.113.40"

	t.Run("FAILOPEN-LOCKOUT-13 another replica sees the lockout", func(t *testing.T) {
		t.Parallel()
		mr := miniredis.RunT(t)
		a, b := newReplica(t, mr), newReplica(t, mr)
		a.outage(ctx, ip, 10)
		blocked, _ := b.IsBlocked(ctx, ip)
		require.False(t, blocked, "before the merge only replica a knows")

		a.advance(2 * time.Second)
		blocked, _ = a.IsBlocked(ctx, ip) // Redis answers: the merge runs
		require.True(t, blocked)

		blocked, left := b.IsBlocked(ctx, ip)
		require.True(t, blocked, "the lockout is in Redis now")
		assert.InDelta(t, time.Minute.Seconds(), left.Seconds(), 5)
	})

	t.Run("FAILOPEN-LOCKOUT-14 merging again changes nothing", func(t *testing.T) {
		t.Parallel()
		mr := miniredis.RunT(t)
		a := newReplica(t, mr)
		a.outage(ctx, ip, 10)
		a.advance(2 * time.Second)
		a.IsBlocked(ctx, ip)
		key := authBlockKey(AuthScopeAPIKey, ip)
		first := mr.TTL(key)

		a.fallback.mu.Lock()
		for _, e := range a.fallback.entries {
			e.synced = 0
		}
		a.fallback.mu.Unlock()
		a.fallback.unsynced.Store(true)
		a.advance(2 * time.Second)
		a.IsBlocked(ctx, ip)

		assert.LessOrEqual(t, mr.TTL(key), first, "a second merge does not extend the lockout")
		assert.Equal(t, "10", mustGet(t, mr, authFailKey(AuthScopeAPIKey, ip)), "nor raise the count")
	})

	t.Run("FAILOPEN-LOCKOUT-15 a longer lockout in Redis is kept", func(t *testing.T) {
		t.Parallel()
		mr := miniredis.RunT(t)
		a := newReplica(t, mr)
		key := authBlockKey(AuthScopeAPIKey, ip)
		require.NoError(t, mr.Set(key, "1"))
		mr.SetTTL(key, 15*time.Minute)
		a.outage(ctx, ip, 10)
		a.advance(2 * time.Second)
		a.IsBlocked(ctx, ip)

		assert.Greater(t, mr.TTL(key), 10*time.Minute)
	})

	t.Run("FAILOPEN-LOCKOUT-16 a merge that fails is tried again", func(t *testing.T) {
		t.Parallel()
		mr := miniredis.RunT(t)
		a := newReplica(t, mr)
		a.outage(ctx, ip, 10)
		a.down.Store(true)
		a.advance(2 * time.Second)
		a.IsBlocked(ctx, ip)
		a.down.Store(false)
		assert.False(t, mr.Exists(authBlockKey(AuthScopeAPIKey, ip)))

		a.advance(2 * time.Second)
		a.IsBlocked(ctx, ip)
		assert.True(t, mr.Exists(authBlockKey(AuthScopeAPIKey, ip)))
	})

	t.Run("FAILOPEN-LOCKOUT-17 merges are spaced and bounded", func(t *testing.T) {
		t.Parallel()
		mr := miniredis.RunT(t)
		a := newReplica(t, mr)
		a.down.Store(true)
		for i := range authMergeBatch + 5 {
			ipN := "198.51.100." + strconv.Itoa(i)
			for range 10 {
				a.RecordFailure(ctx, ipN)
			}
		}
		a.down.Store(false)

		a.advance(2 * time.Second)
		a.IsBlocked(ctx, "unrelated")
		assert.Len(t, mr.Keys(), 2*authMergeBatch, "one merge sends at most one batch, a count and a lockout each")

		a.IsBlocked(ctx, "unrelated")
		assert.Len(t, mr.Keys(), 2*authMergeBatch, "a second merge inside the interval does not run")

		a.advance(2 * time.Second)
		a.IsBlocked(ctx, "unrelated")
		assert.Len(t, mr.Keys(), 2*(authMergeBatch+5), "the rest follows")
	})

	t.Run("FAILOPEN-LOCKOUT-18 with nothing to send, a request makes no extra call", func(t *testing.T) {
		t.Parallel()
		mr := miniredis.RunT(t)
		a := newReplica(t, mr)
		a.advance(2 * time.Second)
		a.IsBlocked(ctx, ip)
		assert.Empty(t, mr.Keys())
	})
}

func mustGet(tb testing.TB, mr *miniredis.Miniredis, key string) string {
	tb.Helper()
	v, err := mr.Get(key)
	require.NoError(tb, err)
	return v
}

// TestDUR333_AFullTableDoesNotScanItselfForEveryNewAddress pins that the process-local lockout
// table, once full, makes room without walking all of it under its mutex for each new address.
// Source addresses are chosen by the client, and the same mutex answers the lockout check of every
// authenticated request while Redis is away, so a flood of new addresses used to cost each of
// those requests a scan of the whole table.
func TestDUR333_FullTableOfLiveLockoutsStaysBounded(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_700_000_000, 0)
	f := newAuthFallback()
	f.now = func() time.Time { return now }

	for i := range maxAuthFallbackEntries {
		key := "blocked-" + strconv.Itoa(i)
		f.record(key, 15*time.Minute)
		f.block(key, 15*time.Minute)
	}
	for i := range 100 {
		now = now.Add(time.Millisecond)
		assert.Equal(t, 1, f.record("overflow-"+strconv.Itoa(i), 15*time.Minute))
	}

	f.mu.Lock()
	size := len(f.entries)
	_, stored := f.entries["overflow-0"]
	f.mu.Unlock()
	assert.LessOrEqual(t, size, maxAuthFallbackEntries)
	assert.False(t, stored, "a new address is not inserted when every slot is a live lockout")
	assert.Positive(t, f.blockedFor("blocked-0"))
}

func TestDUR333_AFullTableDoesNotScanItselfForEveryNewAddress(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_700_000_000, 0)
	f := newAuthFallback()
	f.now = func() time.Time { return now }

	for i := range maxAuthFallbackEntries {
		f.record("fill-"+strconv.Itoa(i), 15*time.Minute)
	}
	f.mu.Lock()
	scansBefore := f.fullScans
	f.mu.Unlock()

	const flood = 1_000
	for i := range flood {
		f.record("flood-"+strconv.Itoa(i), 15*time.Minute)
	}

	f.mu.Lock()
	scans := f.fullScans - scansBefore
	size := len(f.entries)
	f.mu.Unlock()
	assert.LessOrEqual(t, scans, 2, "DUR-333 the table walked itself %d times for %d new addresses", scans, flood)
	assert.LessOrEqual(t, size, maxAuthFallbackEntries, "DUR-333 the table stays bounded")
}
