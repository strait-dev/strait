package ratelimit

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tripHook counts the round trips a client makes: one per command and one per
// pipeline, and keeps the commands in order.
type tripHook struct {
	trips atomic.Int64
	cmds  atomic.Pointer[[]string]
}

func (h *tripHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *tripHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if !isSetupCommand(cmd.Name()) {
			h.trips.Add(1)
			h.note(cmd.Name())
		}
		return next(ctx, cmd)
	}
}

func (h *tripHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		counted := false
		for _, c := range cmds {
			if !isSetupCommand(c.Name()) {
				counted = true
				h.note(c.Name())
			}
		}
		if counted {
			h.trips.Add(1)
		}
		return next(ctx, cmds)
	}
}

// isSetupCommand is a command a new connection sends before the first one the
// caller asked for; it is not a round trip of the request.
func isSetupCommand(name string) bool {
	switch name {
	case "hello", "client", "auth", "select":
		return true
	}
	return false
}

func (h *tripHook) note(name string) {
	for {
		old := h.cmds.Load()
		var next []string
		if old != nil {
			next = append(next, *old...)
		}
		next = append(next, name)
		if h.cmds.CompareAndSwap(old, &next) {
			return
		}
	}
}

func (h *tripHook) commands() []string {
	if c := h.cmds.Load(); c != nil {
		return *c
	}
	return nil
}

func (h *tripHook) reset() {
	h.trips.Store(0)
	h.cmds.Store(nil)
}

func countedLimiter(t *testing.T) (*AuthLimiter, *miniredis.Miniredis, *tripHook) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1})
	hook := &tripHook{}
	client.AddHook(hook)
	t.Cleanup(func() { _ = client.Close() })
	// Open the connection first, so the handshake is not counted.
	require.NoError(t, client.Ping(context.Background()).Err())
	hook.reset()
	return NewAuthLimiter(client, true), mr, hook
}

// A request that authenticates reads the lockout and the failure counter in one
// round trip and sends nothing more when no failure is on record.
func TestAuthLimiter_CheckSucceed_RoundTrips(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("AUTHHOT-1 a clean address costs one round trip", func(t *testing.T) {
		t.Parallel()
		limiter, _, hook := countedLimiter(t)

		check := limiter.CheckScoped(ctx, "203.0.113.7", AuthScopeAPIKey)
		limiter.SucceedScoped(ctx, "203.0.113.7", AuthScopeAPIKey, check)

		assert.False(t, check.Blocked)
		assert.EqualValues(t, 1, hook.trips.Load(), "commands: %v", hook.commands())
		assert.ElementsMatch(t, []string{"pttl", "get"}, hook.commands())
	})

	t.Run("AUTHHOT-2 an address with failures is cleared by the success", func(t *testing.T) {
		t.Parallel()
		limiter, mr, hook := countedLimiter(t)
		for range 3 {
			limiter.RecordFailureScoped(ctx, "203.0.113.8", AuthScopeAPIKey)
		}
		require.True(t, mr.Exists(authFailKey(AuthScopeAPIKey, "203.0.113.8")))
		hook.reset()

		check := limiter.CheckScoped(ctx, "203.0.113.8", AuthScopeAPIKey)
		limiter.SucceedScoped(ctx, "203.0.113.8", AuthScopeAPIKey, check)

		assert.False(t, check.Blocked)
		assert.False(t, mr.Exists(authFailKey(AuthScopeAPIKey, "203.0.113.8")), "the counter is cleared")
		assert.EqualValues(t, 2, hook.trips.Load(), "commands: %v", hook.commands())
		assert.Contains(t, hook.commands(), "del")
	})

	t.Run("AUTHHOT-3 a failure recorded after the check outlives the success", func(t *testing.T) {
		t.Parallel()
		limiter, mr, _ := countedLimiter(t)

		check := limiter.CheckScoped(ctx, "203.0.113.9", AuthScopeAPIKey)
		limiter.RecordFailureScoped(ctx, "203.0.113.9", AuthScopeAPIKey)
		limiter.SucceedScoped(ctx, "203.0.113.9", AuthScopeAPIKey, check)

		assert.True(t, mr.Exists(authFailKey(AuthScopeAPIKey, "203.0.113.9")),
			"a failure counted after the check must not be erased by an unrelated success")
		got, err := mr.Get(authFailKey(AuthScopeAPIKey, "203.0.113.9"))
		require.NoError(t, err)
		assert.Equal(t, "1", got)
	})

	t.Run("AUTHHOT-4 a locked-out address is refused with its remaining time", func(t *testing.T) {
		t.Parallel()
		limiter, _, _ := countedLimiter(t)
		for range 10 {
			limiter.RecordFailureScoped(ctx, "203.0.113.10", AuthScopeAPIKey)
		}

		check := limiter.CheckScoped(ctx, "203.0.113.10", AuthScopeAPIKey)

		require.True(t, check.Blocked)
		assert.InDelta(t, time.Minute.Seconds(), check.RetryAfter.Seconds(), 5)
	})

	t.Run("AUTHHOT-5 the scopes keep their own counters", func(t *testing.T) {
		t.Parallel()
		limiter, mr, _ := countedLimiter(t)
		limiter.RecordFailureScoped(ctx, "203.0.113.11", AuthScopeOIDC)

		check := limiter.CheckScoped(ctx, "203.0.113.11", AuthScopeAPIKey)
		limiter.SucceedScoped(ctx, "203.0.113.11", AuthScopeAPIKey, check)

		assert.True(t, mr.Exists(authFailKey(AuthScopeOIDC, "203.0.113.11")), "another scope is not touched")
	})
}

// The check keeps the lockout that holds while Redis is unreachable.
func TestAuthLimiter_Check_RedisDown(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("AUTHHOT-6 a lockout counted here still refuses", func(t *testing.T) {
		t.Parallel()
		limiter := deadRedisLimiter(t)
		for range 10 {
			limiter.RecordFailureScoped(ctx, "203.0.113.12", AuthScopeAPIKey)
		}

		check := limiter.CheckScoped(ctx, "203.0.113.12", AuthScopeAPIKey)

		require.True(t, check.Blocked, "ten failures lock the address out while Redis is down")
		assert.InDelta(t, time.Minute.Seconds(), check.RetryAfter.Seconds(), 5)
	})

	t.Run("AUTHHOT-6b a success clears what was counted here", func(t *testing.T) {
		t.Parallel()
		limiter := deadRedisLimiter(t)
		for range 3 {
			limiter.RecordFailureScoped(ctx, "203.0.113.13", AuthScopeAPIKey)
		}

		check := limiter.CheckScoped(ctx, "203.0.113.13", AuthScopeAPIKey)
		require.False(t, check.Blocked)
		limiter.SucceedScoped(ctx, "203.0.113.13", AuthScopeAPIKey, check)

		assert.Zero(t, limiter.fallback.size.Load())
	})

	t.Run("AUTHHOT-7 a check Redis cannot answer is not taken for a clean address", func(t *testing.T) {
		t.Parallel()
		limiter := deadRedisLimiter(t)

		check := limiter.CheckScoped(ctx, "203.0.113.14", AuthScopeAPIKey)

		assert.False(t, check.Blocked)
		assert.True(t, check.failures, "the success must still try to clear the counter")
	})

	t.Run("AUTHHOT-8 a failure counted here before Redis answers is cleared by a success", func(t *testing.T) {
		t.Parallel()
		limiter, mr, _ := countedLimiter(t)
		limiter.fallback.record(authFailKey(AuthScopeAPIKey, "203.0.113.15"), authFailWindow())

		check := limiter.CheckScoped(ctx, "203.0.113.15", AuthScopeAPIKey)
		limiter.SucceedScoped(ctx, "203.0.113.15", AuthScopeAPIKey, check)

		assert.Zero(t, limiter.fallback.size.Load())
		assert.False(t, mr.Exists(authFailKey(AuthScopeAPIKey, "203.0.113.15")))
	})
}

// fakeGuard is a lockout that has only the three calls.
type fakeGuard struct{ calls []string }

func (g *fakeGuard) IsBlockedScoped(context.Context, string, string) (bool, time.Duration) {
	g.calls = append(g.calls, "blocked")
	return false, 0
}

func (g *fakeGuard) RecordFailureScoped(context.Context, string, string) {
	g.calls = append(g.calls, "record")
}

func (g *fakeGuard) ResetScoped(context.Context, string, string) { g.calls = append(g.calls, "reset") }

func TestCheckSucceed_GuardWithoutCheck(t *testing.T) {
	t.Parallel()

	t.Run("AUTHHOT-9 a lockout with the three calls keeps its contract", func(t *testing.T) {
		t.Parallel()
		g := &fakeGuard{}

		check := Check(context.Background(), g, "203.0.113.16", AuthScopeAPIKey)
		Succeed(context.Background(), g, "203.0.113.16", AuthScopeAPIKey, check)

		assert.Equal(t, []string{"blocked", "reset"}, g.calls)
	})

	t.Run("AUTHHOT-10 the limiter answers through the helpers", func(t *testing.T) {
		t.Parallel()
		limiter, _, hook := countedLimiter(t)

		check := Check(context.Background(), limiter, "203.0.113.17", AuthScopeAPIKey)
		Succeed(context.Background(), limiter, "203.0.113.17", AuthScopeAPIKey, check)

		assert.EqualValues(t, 1, hook.trips.Load())
	})

	t.Run("AUTHHOT-11 a limiter that is off lets the address through", func(t *testing.T) {
		t.Parallel()
		var limiter *AuthLimiter

		check := limiter.CheckScoped(context.Background(), "203.0.113.18", AuthScopeAPIKey)
		limiter.SucceedScoped(context.Background(), "203.0.113.18", AuthScopeAPIKey, check)

		assert.False(t, check.Blocked)
	})
}

// The lockout read can ride in a pipeline the caller sends with other reads, so
// a request that needs the lockout and its credential pays one round trip.
func TestAuthLimiter_QueueCheck(t *testing.T) {
	t.Parallel()

	t.Run("AUTHHINT-1 a queued check shares its round trip with another read", func(t *testing.T) {
		t.Parallel()

		limiter, mr, hook := countedLimiter(t)
		require.NoError(t, mr.Set("other", "value"))
		hook.reset()

		pipe, pctx := limiter.Pipeline(context.Background())
		require.NotNil(t, pipe)
		queued := limiter.QueueCheck(pctx, pipe, "198.51.100.7", AuthScopeAPIKey)
		other := pipe.Get(pctx, "other")
		_, err := pipe.Exec(pctx)
		require.ErrorIs(t, err, redis.Nil, "the counter of a clean address is missing, which is not a fault")

		check := queued.Resolve(pctx, err)
		assert.False(t, check.Blocked)
		assert.False(t, check.failures, "no counter is on record")
		assert.Equal(t, "value", other.Val())
		assert.EqualValues(t, 1, hook.trips.Load(), "the lockout and the other read are one round trip")
	})

	t.Run("AUTHHINT-2 a queued check answers as CheckScoped does", func(t *testing.T) {
		t.Parallel()

		limiter, _, _ := countedLimiter(t)
		ctx := context.Background()
		for range 3 {
			limiter.RecordFailureScoped(ctx, "198.51.100.8", AuthScopeAPIKey)
		}
		for range 30 {
			limiter.RecordFailureScoped(ctx, "198.51.100.9", AuthScopeAPIKey)
		}

		for _, ip := range []string{"198.51.100.8", "198.51.100.9", "198.51.100.10"} {
			pipe, pctx := limiter.Pipeline(ctx)
			queued := limiter.QueueCheck(pctx, pipe, ip, AuthScopeAPIKey)
			_, err := pipe.Exec(pctx)
			require.True(t, err == nil || errors.Is(err, redis.Nil), "%s: %v", ip, err)
			got := queued.Resolve(pctx, err)
			want := limiter.CheckScoped(ctx, ip, AuthScopeAPIKey)
			assert.Equal(t, want.Blocked, got.Blocked, ip)
			assert.Equal(t, want.failures, got.failures, ip)
			assert.InDelta(t, want.RetryAfter.Seconds(), got.RetryAfter.Seconds(), 1, ip)
		}
	})

	t.Run("AUTHHINT-3 a pipeline Redis could not answer is not taken for a clean address", func(t *testing.T) {
		t.Parallel()

		limiter, _, _ := countedLimiter(t)
		ctx := context.Background()
		pipe, pctx := limiter.Pipeline(ctx)
		queued := limiter.QueueCheck(pctx, pipe, "198.51.100.11", AuthScopeAPIKey)
		got := queued.Resolve(pctx, errors.New("redis unavailable"))
		assert.True(t, got.failures, "a counter may be on record, so a success clears it")
		assert.False(t, got.Blocked)
	})

	t.Run("AUTHHINT-4 a lockout counted here still refuses when the pipeline failed", func(t *testing.T) {
		t.Parallel()

		limiter := deadRedisLimiter(t)
		ctx := context.Background()
		for range 10 {
			limiter.RecordFailureScoped(ctx, "198.51.100.12", AuthScopeAPIKey)
		}
		pipe, pctx := limiter.Pipeline(ctx)
		queued := limiter.QueueCheck(pctx, pipe, "198.51.100.12", AuthScopeAPIKey)
		_, err := pipe.Exec(pctx)
		require.Error(t, err)
		got := queued.Resolve(pctx, err)
		assert.True(t, got.Blocked)
		assert.Positive(t, got.RetryAfter)
	})

	t.Run("AUTHHINT-5 a limiter that is off queues nothing and lets the address through", func(t *testing.T) {
		t.Parallel()

		off := NewAuthLimiter(nil, false)
		pipe, _ := off.Pipeline(context.Background())
		assert.Nil(t, pipe)
		queued := off.QueueCheck(context.Background(), nil, "198.51.100.13", AuthScopeAPIKey)
		assert.Equal(t, AuthCheck{}, queued.Resolve(context.Background(), nil))
	})
}
