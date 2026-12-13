package usage

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/redisadapter"
)

func TestRedisCache(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	newRedis := func(t *testing.T) (*RedisCache, *miniredis.Miniredis) {
		t.Helper()
		mr := miniredis.RunT(t)
		client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		t.Cleanup(func() { _ = client.Close() })
		return NewRedisCache(client), mr
	}

	t.Run("USE-115 set, get, expire, and delete", func(t *testing.T) {
		t.Parallel()
		cache, mr := newRedis(t)
		require.NoError(t, cache.Set(ctx, "k", 5, time.Minute))
		v, ok, err := cache.Get(ctx, "k")
		require.NoError(t, err)
		assert.True(t, ok)
		assert.EqualValues(t, 5, v)

		mr.FastForward(2 * time.Minute)
		_, ok, err = cache.Get(ctx, "k")
		require.NoError(t, err)
		assert.False(t, ok)

		require.NoError(t, cache.Set(ctx, "k", 1, time.Minute))
		require.NoError(t, cache.Delete(ctx, "k"))
		_, ok, _ = cache.Get(ctx, "k")
		assert.False(t, ok)
		require.NoError(t, cache.Delete(ctx))
	})

	t.Run("USE-115 AddIfPresent adds to a live key and never creates a partial count", func(t *testing.T) {
		t.Parallel()
		cache, _ := newRedis(t)
		require.NoError(t, cache.AddIfPresent(ctx, "missing", 3))
		_, ok, err := cache.Get(ctx, "missing")
		require.NoError(t, err)
		assert.False(t, ok, "INCRBY alone would have created a key holding only the delta")

		require.NoError(t, cache.Set(ctx, "live", 10, time.Minute))
		require.NoError(t, cache.AddIfPresent(ctx, "live", 4))
		v, _, _ := cache.Get(ctx, "live")
		assert.EqualValues(t, 14, v)
	})

	t.Run("USE-Q12 a Redis outage costs only a reload, never a wrong answer", func(t *testing.T) {
		t.Parallel()
		cache, mr := newRedis(t)
		counts := NewCounts(cache, time.Minute)
		mr.Close()
		w := WindowAt(PeriodDay, fixedNow)
		v, err := counts.Used(ctx, "p1", MeterRuns, w, func(context.Context) (int64, error) { return 8, nil })
		require.NoError(t, err)
		assert.EqualValues(t, 8, v)
		counts.Applied(ctx, "p1", MeterRuns, 1, fixedNow) // must not panic or block on a dead Redis
	})

	t.Run("USE-115 Counts over Redis shares one count across two service processes", func(t *testing.T) {
		t.Parallel()
		cache, _ := newRedis(t)
		a, b := NewCounts(cache, time.Minute), NewCounts(cache, time.Minute)
		w := WindowAt(PeriodDay, fixedNow)
		_, err := a.Used(ctx, "p1", MeterRuns, w, func(context.Context) (int64, error) { return 2, nil })
		require.NoError(t, err)
		v, err := b.Used(ctx, "p1", MeterRuns, w, func(context.Context) (int64, error) { return 99, nil })
		require.NoError(t, err)
		assert.EqualValues(t, 2, v)
		a.Applied(ctx, "p1", MeterRuns, 1, fixedNow)
		v, _ = b.Used(ctx, "p1", MeterRuns, w, func(context.Context) (int64, error) { return 99, nil })
		assert.EqualValues(t, 3, v)
	})
}

// deadlineRecorder notes how long each command was given. It sits inside the
// adapter hook, so it sees the deadline the adapter put on the command.
type deadlineRecorder struct {
	mu    sync.Mutex
	given map[string]time.Duration
}

func (r *deadlineRecorder) DialHook(next redis.DialHook) redis.DialHook { return next }

func (r *deadlineRecorder) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (r *deadlineRecorder) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if deadline, ok := ctx.Deadline(); ok {
			r.mu.Lock()
			r.given[cmd.Name()] = time.Until(deadline)
			r.mu.Unlock()
		}
		return next(ctx, cmd)
	}
}

// The count cache only makes reads cheaper, and a request waits for it, so every
// command it sends has the short call deadline.
func TestREST184_UsageCountCommandsHaveTheCallDeadline(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr(), ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = client.Close() })
	recorder := &deadlineRecorder{given: map[string]time.Duration{}}
	client.AddHook(redisadapter.New(redisadapter.Config{
		CallTimeout:        time.Minute,
		GuardedCallTimeout: time.Hour,
		PatientCallTimeout: time.Hour,
	}))
	client.AddHook(recorder)
	cache := NewRedisCache(client)
	ctx := t.Context()

	require.NoError(t, cache.Set(ctx, "k", 5, time.Minute))
	_, _, err := cache.Get(ctx, "k")
	require.NoError(t, err)
	require.NoError(t, cache.AddIfPresent(ctx, "k", 1))
	require.NoError(t, cache.Delete(ctx, "k"))

	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	for _, command := range []string{"get", "set", "evalsha", "del"} {
		require.Contains(t, recorder.given, command)
		assert.LessOrEqual(t, recorder.given[command], time.Minute, command)
	}
}
