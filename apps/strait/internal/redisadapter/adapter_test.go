package redisadapter_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/redisadapter"
	"strait/internal/testutil/netfault"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	callTimeout    = 40 * time.Millisecond
	guardedTimeout = 400 * time.Millisecond
	patientTimeout = 900 * time.Millisecond
	failures       = 3
)

type fixture struct {
	client  *redis.Client
	proxy   *netfault.Proxy
	adapter *redisadapter.Adapter
}

func newFixture(t *testing.T, cooldown time.Duration) *fixture {
	t.Helper()

	server := miniredis.RunT(t)
	proxy, err := netfault.New(server.Addr())
	require.NoError(t, err)
	t.Cleanup(proxy.Close)

	client := redis.NewClient(&redis.Options{Addr: proxy.Addr(), ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = client.Close() })

	adapter := redisadapter.New(redisadapter.Config{
		CallTimeout:        callTimeout,
		GuardedCallTimeout: guardedTimeout,
		PatientCallTimeout: patientTimeout,
		Failures:           failures,
		Cooldown:           cooldown,
	})
	client.AddHook(adapter)
	return &fixture{client: client, proxy: proxy, adapter: adapter}
}

func (f *fixture) get(ctx context.Context, use redisadapter.Use) (time.Duration, error) {
	start := time.Now()
	err := f.client.Get(redisadapter.With(ctx, use), "k").Err()
	if err == redis.Nil { //nolint:errorlint // go-redis returns the sentinel itself
		err = nil
	}
	return time.Since(start), err
}

// open drives the breaker of use's class open with failing calls.
func (f *fixture) open(t *testing.T, use redisadapter.Use) {
	t.Helper()
	for range failures {
		_, err := f.get(t.Context(), use)
		require.Error(t, err)
	}
	require.Equal(t, redisadapter.StateOpen, f.adapter.State(use))
}

func TestREST160_ACallToAHungRedisReturnsWithinItsDeadline(t *testing.T) {
	t.Parallel()

	t.Run("REST-160 a request path call waits tens of milliseconds", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, time.Hour)
		_, err := f.get(t.Context(), redisadapter.RateLimit)
		require.NoError(t, err)

		f.proxy.Blackhole()
		took, err := f.get(t.Context(), redisadapter.RateLimit)

		require.Error(t, err)
		assert.GreaterOrEqual(t, took, callTimeout)
		assert.Less(t, took, guardedTimeout)
	})

	t.Run("REST-160 a guarded call waits the longer deadline", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, time.Hour)
		f.proxy.Blackhole()

		took, err := f.get(t.Context(), redisadapter.SensitiveRateLimit)

		require.Error(t, err)
		assert.GreaterOrEqual(t, took, guardedTimeout)
		assert.Less(t, took, 4*guardedTimeout)
	})
}

func TestREST161_TheBreakerOpensAndFailsFast(t *testing.T) {
	t.Parallel()

	t.Run("REST-161 an open breaker rejects without calling Redis", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, time.Hour)
		f.proxy.Blackhole()
		f.open(t, redisadapter.RateLimit)

		took, err := f.get(t.Context(), redisadapter.RateLimit)

		require.ErrorIs(t, err, redisadapter.ErrUnavailable)
		assert.Less(t, took, callTimeout/2)
	})

	t.Run("REST-161 an open breaker rejects a pipeline", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, time.Hour)
		f.proxy.Refuse()
		f.open(t, redisadapter.RateLimit)

		_, err := f.client.TxPipelined(redisadapter.With(t.Context(), redisadapter.RateLimit), func(p redis.Pipeliner) error {
			p.Incr(t.Context(), "k")
			return nil
		})

		require.ErrorIs(t, err, redisadapter.ErrUnavailable)
	})

	t.Run("REST-161 an error reply from Redis does not open the breaker", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, time.Hour)
		ctx := redisadapter.With(t.Context(), redisadapter.RateLimit)
		require.NoError(t, f.client.LPush(ctx, "list", "a").Err())

		for range 2 * failures {
			require.Error(t, f.client.Get(ctx, "list").Err())
		}

		assert.Equal(t, redisadapter.StateClosed, f.adapter.State(redisadapter.RateLimit))
	})

	t.Run("REST-161 a caller that gives up does not count against Redis", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, time.Hour)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		for range 2 * failures {
			_, err := f.get(ctx, redisadapter.RateLimit)
			require.Error(t, err)
		}

		assert.Equal(t, redisadapter.StateClosed, f.adapter.State(redisadapter.RateLimit))
	})

	t.Run("REST-161 a short deadline failure leaves guarded calls running", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, time.Hour)
		f.proxy.Blackhole()
		f.open(t, redisadapter.RateLimit)

		_, err := f.get(t.Context(), redisadapter.SensitiveRateLimit)

		require.Error(t, err)
		require.NotErrorIs(t, err, redisadapter.ErrUnavailable)
	})
}

func TestREST162_TheBreakerHalfOpensAndCloses(t *testing.T) {
	t.Parallel()
	const cooldown = 100 * time.Millisecond

	t.Run("REST-162 a probe on a new connection closes the breaker", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, cooldown)
		f.proxy.Refuse()
		f.open(t, redisadapter.RateLimit)
		f.proxy.Heal()

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			_, err := f.get(t.Context(), redisadapter.RateLimit)
			assert.NoError(c, err)
		}, 2*time.Second, 20*time.Millisecond)
		assert.Equal(t, redisadapter.StateClosed, f.adapter.State(redisadapter.RateLimit))
	})

	t.Run("REST-162 a probe that fails opens the breaker again and it half-opens later", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, cooldown)
		f.proxy.Blackhole()
		f.open(t, redisadapter.RateLimit)

		time.Sleep(2 * cooldown)
		_, err := f.get(t.Context(), redisadapter.RateLimit)
		require.Error(t, err)
		require.NotErrorIs(t, err, redisadapter.ErrUnavailable, "the probe must reach Redis")
		require.Equal(t, redisadapter.StateOpen, f.adapter.State(redisadapter.RateLimit))

		time.Sleep(2 * cooldown)
		_, err = f.get(t.Context(), redisadapter.RateLimit)
		require.NotErrorIs(t, err, redisadapter.ErrUnavailable, "the breaker must half-open again")
	})

	t.Run("REST-162 a probe outlives the caller that started it", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, cooldown)
		f.proxy.Refuse()
		f.open(t, redisadapter.RateLimit)
		f.proxy.Heal()
		time.Sleep(2 * cooldown)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, _ = f.get(ctx, redisadapter.RateLimit)

		assert.Equal(t, redisadapter.StateClosed, f.adapter.State(redisadapter.RateLimit))
	})
}

func TestREST164_AnOpenBreakerNeverSkipsACacheInvalidation(t *testing.T) {
	t.Parallel()

	f := newFixture(t, time.Hour)
	ctx := redisadapter.With(t.Context(), redisadapter.CacheInvalidate)
	require.NoError(t, f.client.Set(ctx, "k", "stale", 0).Err())
	f.proxy.Refuse()
	f.open(t, redisadapter.RateLimit)
	f.open(t, redisadapter.SensitiveRateLimit)
	f.proxy.Heal()

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		deleted, err := f.client.Del(ctx, "k").Result()
		assert.NoError(c, err)
		assert.EqualValues(c, 1, deleted)
	}, 2*time.Second, 20*time.Millisecond)
	assert.Equal(t, redisadapter.StateOpen, f.adapter.State(redisadapter.SensitiveRateLimit))
}

// TestREST173_SecurityCallsKeepTheReadTimeout covers a Redis that is slow but
// alive: the login lockout must still be enforced and a revocation or
// invalidation must still arrive, so their bound is the one they always had.
func TestREST173_SecurityCallsKeepTheReadTimeout(t *testing.T) {
	t.Parallel()

	for name, use := range map[string]redisadapter.Use{
		"login lockout":      redisadapter.AuthLockout,
		"cache invalidation": redisadapter.CacheInvalidate,
		"revocation publish": redisadapter.ControlPublish,
	} {
		t.Run("REST-173 "+name+" waits for a slow redis", func(t *testing.T) {
			t.Parallel()
			f := newFixture(t, time.Hour)
			f.proxy.Blackhole()

			took, err := f.get(t.Context(), use)

			require.Error(t, err)
			assert.GreaterOrEqual(t, took, patientTimeout)
		})
	}

	t.Run("REST-173 a revocation publish is sent with every breaker open", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, time.Hour)
		f.proxy.Refuse()
		f.open(t, redisadapter.RateLimit)
		f.open(t, redisadapter.SensitiveRateLimit)
		f.open(t, redisadapter.AuthLockout)
		f.proxy.Heal()
		ctx := redisadapter.With(t.Context(), redisadapter.ControlPublish)

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.NoError(c, f.client.Publish(ctx, "apikey:revoked:k", "1").Err())
		}, 2*time.Second, 20*time.Millisecond)
		assert.Equal(t, redisadapter.StateOpen, f.adapter.State(redisadapter.AuthLockout))
	})

	t.Run("REST-173 the lockout breaker is its own", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, time.Hour)
		f.proxy.Refuse()
		f.open(t, redisadapter.SensitiveRateLimit)

		assert.Equal(t, redisadapter.StateClosed, f.adapter.State(redisadapter.AuthLockout))
	})
}
