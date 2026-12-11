package ratelimit

import (
	"context"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/redisadapter"
)

// commandLog records what a client sends to Redis, one entry per round trip.
type commandLog struct {
	mu    sync.Mutex
	names []string
}

func (*commandLog) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) { return next(ctx, network, addr) }
}

func (c *commandLog) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		switch name := cmd.Name(); name {
		case "hello", "client", "auth", "ping":
		default:
			c.mu.Lock()
			c.names = append(c.names, name)
			c.mu.Unlock()
		}
		return next(ctx, cmd)
	}
}

func (c *commandLog) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (c *commandLog) sent() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.names...)
}

func leaseNode(tb testing.TB, server *miniredis.Miniredis, hooks ...redis.Hook) (*RedisRateLimiter, *commandLog) {
	tb.Helper()
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	tb.Cleanup(func() { _ = client.Close() })
	for _, hook := range hooks {
		client.AddHook(hook)
	}
	log := &commandLog{}
	client.AddHook(log)
	return NewRedisRateLimiter(client, true), log
}

func counted(tb testing.TB, server *miniredis.Miniredis, key string) int {
	tb.Helper()
	value, err := server.Get(key)
	require.NoError(tb, err)
	n, err := strconv.Atoi(value)
	require.NoError(tb, err)
	return n
}

func TestREST174_AHotKeyCostsFarFewerRoundTripsThanRequests(t *testing.T) {
	t.Parallel()
	const key = "rl:project:hot"
	spent := func(t *testing.T) (*RedisRateLimiter, *commandLog) {
		t.Helper()
		limiter, log := leaseNode(t, miniredis.RunT(t))
		for request := 1; request <= 1000; request++ {
			result := limiter.AllowOrLocal(t.Context(), key, 1000, time.Minute)
			require.True(t, result.Allowed, "request %d", request)
			require.Equal(t, 1000-request, result.Remaining, "request %d", request)
		}
		return limiter, log
	}

	t.Run("REST-174 one node admits exactly the limit and reports what is left", func(t *testing.T) {
		t.Parallel()
		limiter, log := spent(t)
		assert.Less(t, len(log.sent()), 100, "round trips for 1000 requests")
		assert.False(t, limiter.AllowOrLocal(t.Context(), key, 1000, time.Minute).Allowed)
	})

	t.Run("REST-174 refusing an exhausted key needs no round trip", func(t *testing.T) {
		t.Parallel()
		limiter, log := spent(t)
		require.False(t, limiter.AllowOrLocal(t.Context(), key, 1000, time.Minute).Allowed)
		before := len(log.sent())
		for range 100 {
			assert.False(t, limiter.AllowOrLocal(t.Context(), key, 1000, time.Minute).Allowed)
		}
		assert.Len(t, log.sent(), before)
	})

	t.Run("REST-174 the script text is sent once", func(t *testing.T) {
		t.Parallel()
		_, log := spent(t)
		sent := log.sent()
		assert.Equal(t, []string{"evalsha", "eval", "evalsha"}, sent[:3])
		assert.NotContains(t, sent[2:], "eval")
	})
}

func TestREST175_NodesSharingAKeyDoNotExceedItsLimit(t *testing.T) {
	t.Parallel()
	server := miniredis.RunT(t)

	t.Run("REST-175 three busy nodes admit the limit between them", func(t *testing.T) {
		t.Parallel()

		var admitted atomic.Int64
		var wg conc.WaitGroup
		for range 3 {
			limiter, _ := leaseNode(t, server)
			for range 8 {
				wg.Go(func() {
					for range 100 {
						if limiter.AllowOrLocal(t.Context(), "rl:project:shared", 500, time.Minute).Allowed {
							admitted.Add(1)
						}
					}
				})
			}
		}
		wg.Wait()
		assert.Equal(t, int64(500), admitted.Load())
	})

	t.Run("REST-175 a node that served one request holds nothing back", func(t *testing.T) {
		t.Parallel()

		limiter, _ := leaseNode(t, server)
		require.True(t, limiter.AllowOrLocal(t.Context(), "rl:project:quiet", 1000, time.Minute).Allowed)
		assert.Equal(t, 1, counted(t, server, "rl:project:quiet"))
	})

	t.Run("REST-175 a slice is never more than a tenth of what is left", func(t *testing.T) {
		t.Parallel()

		limiter, _ := leaseNode(t, server)
		for served := 1; served <= 99; served++ {
			require.True(t, limiter.AllowOrLocal(t.Context(), "rl:project:slice", 100, time.Minute).Allowed)
			held := counted(t, server, "rl:project:slice") - served
			require.LessOrEqual(t, held, max((100-served)/10, 0)+1, "after %d requests", served)
		}
	})
}

func TestREST176_ASliceEndsWithItsWindow(t *testing.T) {
	t.Parallel()
	server := miniredis.RunT(t)
	limiter, _ := leaseNode(t, server)
	now := time.Now()
	var mu sync.Mutex
	limiter.leased.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }

	//nolint:paralleltest,tparallel // the subtests share state and run in order
	t.Run("REST-176 an exhausted key is admitted again once the window ends", func(t *testing.T) {
		require.True(t, limiter.AllowOrLocal(t.Context(), "rl:project:window", 1, time.Minute).Allowed)
		require.False(t, limiter.AllowOrLocal(t.Context(), "rl:project:window", 1, time.Minute).Allowed)

		server.FastForward(time.Minute)
		mu.Lock()
		now = now.Add(time.Minute)
		mu.Unlock()
		assert.True(t, limiter.AllowOrLocal(t.Context(), "rl:project:window", 1, time.Minute).Allowed)
	})

	t.Run("REST-176 a raised limit is asked for again", func(t *testing.T) {
		t.Parallel()

		require.True(t, limiter.AllowOrLocal(t.Context(), "rl:project:raised", 1, time.Minute).Allowed)
		require.False(t, limiter.AllowOrLocal(t.Context(), "rl:project:raised", 1, time.Minute).Allowed)
		assert.True(t, limiter.AllowOrLocal(t.Context(), "rl:project:raised", 5, time.Minute).Allowed)
	})
}

func TestREST177_ASliceDoesNotWeakenTheFailurePolicy(t *testing.T) {
	t.Parallel()
	server := miniredis.RunT(t)
	// As in production, the breaker stops the calls an outage would make wait.
	limiter, _ := leaseNode(t, server, redisadapter.New(redisadapter.Config{
		CallTimeout: time.Second, GuardedCallTimeout: time.Second,
	}))
	for range 50 {
		require.True(t, limiter.AllowOrLocal(t.Context(), "rl:project:outage", 100, time.Minute).Allowed)
	}
	_, err := limiter.AllowStrict(t.Context(), "rl:audit_export:p", 100, time.Minute)
	require.NoError(t, err)
	server.Close()

	t.Run("REST-177 the general limit goes on, counted on this node", func(t *testing.T) {
		t.Parallel()

		admitted := 0
		for range 300 {
			if limiter.AllowOrLocal(t.Context(), "rl:project:outage", 100, time.Minute).Allowed {
				admitted++
			}
		}
		assert.GreaterOrEqual(t, admitted, 100, "the local window")
		assert.LessOrEqual(t, admitted, 110, "plus at most the slice already held")
	})

	t.Run("REST-177 a sensitive limit refuses at once", func(t *testing.T) {
		t.Parallel()

		_, err := limiter.AllowStrict(t.Context(), "rl:audit_export:p", 100, time.Minute)
		assert.Error(t, err)
	})
}

func TestREST178_AScriptRedisForgotIsLoadedAgain(t *testing.T) {
	t.Parallel()
	server := miniredis.RunT(t)
	limiter, log := leaseNode(t, server)
	require.True(t, limiter.AllowOrLocal(t.Context(), "rl:project:script", 10, time.Minute).Allowed)
	admin := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = admin.Close() })
	require.NoError(t, admin.ScriptFlush(t.Context()).Err())

	t.Run("REST-178 the next lease still counts in Redis", func(t *testing.T) {
		t.Parallel()

		before := len(log.sent())
		require.True(t, limiter.AllowOrLocal(t.Context(), "rl:project:script", 10, time.Minute).Allowed)
		assert.Equal(t, 2, counted(t, server, "rl:project:script"))
		assert.Equal(t, []string{"evalsha", "eval"}, log.sent()[before:])
	})
}
