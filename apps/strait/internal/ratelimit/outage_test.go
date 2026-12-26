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

	"strait/internal/testutil/tasks"
)

// outage fails every command while away is set.
type outage struct{ away *atomic.Bool }

func (outage) DialHook(next redis.DialHook) redis.DialHook { return next }

func (o outage) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if o.away.Load() {
			err := errors.New("redis is away")
			cmd.SetErr(err)
			return err
		}
		return next(ctx, cmd)
	}
}

func (outage) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// outageNode is a node whose Redis can be away and come back, with a clock the test moves.
func outageNode(t *testing.T) (node *RedisRateLimiter, away *atomic.Bool, log *commandLog, pass func(time.Duration)) {
	t.Helper()
	server := miniredis.RunT(t)
	node, log = leaseNode(t, server)
	away = &atomic.Bool{}
	node.client.AddHook(outage{away: away})
	start := time.Now()
	var moved atomic.Int64
	now := func() time.Time { return start.Add(time.Duration(moved.Load())) }
	node.local.now, node.leased.now = now, now
	return node, away, log, func(d time.Duration) {
		moved.Add(int64(d))
		server.FastForward(d)
	}
}

// REST-113: while Redis is down each node counts the limit of a project on its own, and its return does not
// give the keys their limit a second time.
func TestREST113_TheReturnOfRedisDoesNotOpenTheLimitAgain(t *testing.T) {
	t.Parallel()
	const limit = 20
	admit := func(node *RedisRateLimiter, key string, requests int) int {
		admitted := 0
		for range requests {
			if node.AllowOrLocal(t.Context(), key, limit, time.Minute).Allowed {
				admitted++
			}
		}
		return admitted
	}

	t.Run("a key that used up its limit waits for the end of the window and asks Redis nothing", func(t *testing.T) {
		t.Parallel()
		node, away, log, pass := outageNode(t)
		away.Store(true)
		require.Equal(t, limit, admit(node, "rl:project:a", 50))
		away.Store(false)
		before := len(log.sent())
		assert.Zero(t, admit(node, "rl:project:a", 50))
		assert.Len(t, log.sent(), before)

		pass(time.Minute)
		assert.Equal(t, limit, admit(node, "rl:project:a", 50), "the next window is open")
	})

	t.Run("a key with some left has only that", func(t *testing.T) {
		t.Parallel()
		node, away, _, _ := outageNode(t)
		away.Store(true)
		require.Equal(t, 5, admit(node, "rl:project:b", 5))
		away.Store(false)
		assert.Equal(t, limit-5, admit(node, "rl:project:b", 50))
		assert.Equal(t, limit, admit(node, "rl:project:other", 50), "a key that nobody used while Redis was away")
	})

	t.Run("two nodes admit at most the limit each, and the shared window counts the rest", func(t *testing.T) {
		t.Parallel()
		node, away, _, _ := outageNode(t)
		other := NewRedisRateLimiter(node.client, true)
		away.Store(true)
		require.Equal(t, limit, admit(node, "rl:project:c", limit))
		require.Equal(t, 2, admit(other, "rl:project:c", 2))
		away.Store(false)
		assert.Zero(t, admit(node, "rl:project:c", 50))
		assert.Equal(t, limit-2, admit(other, "rl:project:c", 50))
	})

	t.Run("slices start at one request again, and one call of a key is in flight", func(t *testing.T) {
		t.Parallel()
		node, away, log, pass := outageNode(t)
		away.Store(true)
		for range 200 {
			node.AllowOrLocal(t.Context(), "rl:project:d", 100_000, time.Minute)
		}
		away.Store(false)
		pass(time.Minute)
		before := len(log.sent())
		group := tasks.New(t)
		for range 50 {
			group.Go(func() {
				assert.True(t, node.AllowOrLocal(t.Context(), "rl:project:d", 100_000, time.Minute).Allowed)
			})
		}
		group.Wait()
		// Slices of 1, 2, 4, 8, 16 and 32 requests serve 50. Each may need its text sent once.
		assert.LessOrEqual(t, len(log.sent())-before, 8)
		value, err := node.client.Get(t.Context(), "rl:project:d").Int()
		require.NoError(t, err)
		assert.LessOrEqual(t, value, 63, "a slice that grew in the outage would have taken a thousand")
	})
}
