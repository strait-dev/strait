package redisadapter_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/redisadapter"
	"strait/internal/testutil/netfault"
)

const (
	callTimeout    = 40 * time.Millisecond
	guardedTimeout = 400 * time.Millisecond
	patientTimeout = 900 * time.Millisecond
	failures       = 3
	// unhurried bounds nothing a test waits for: it is the deadline of a call
	// to a Redis that answers, so a loaded machine cannot turn the answer into
	// a failure.
	unhurried = time.Minute
)

type fixture struct {
	client  *redis.Client
	proxy   *netfault.Proxy
	adapter *redisadapter.Adapter
	sent    *sent
}

// sent records what the adapter passes on to Redis: this hook runs inside the
// adapter's.
type sent struct {
	count atomic.Int64
	// left is the time the last command had until its deadline.
	left atomic.Int64
}

func (s *sent) DialHook(next redis.DialHook) redis.DialHook { return next }

func (s *sent) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		s.record(ctx)
		return next(ctx, cmd)
	}
}

func (s *sent) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		s.record(ctx)
		return next(ctx, cmds)
	}
}

func (s *sent) record(ctx context.Context) {
	s.count.Add(1)
	if deadline, ok := ctx.Deadline(); ok {
		s.left.Store(int64(time.Until(deadline)))
	}
}

func (s *sent) timeLeft() time.Duration { return time.Duration(s.left.Load()) }

// newFixture is for a Redis that does not answer, where the short deadlines are
// what a test waits for.
func newFixture(t *testing.T, cooldown time.Duration) *fixture {
	t.Helper()
	return newFixtureWith(t, redisadapter.Config{
		CallTimeout:        callTimeout,
		GuardedCallTimeout: guardedTimeout,
		PatientCallTimeout: patientTimeout,
		Failures:           failures,
		Cooldown:           cooldown,
	})
}

// newAnsweringFixture is for a Redis that answers whatever it is sent.
func newAnsweringFixture(t *testing.T, cooldown time.Duration) *fixture {
	t.Helper()
	return newFixtureWith(t, redisadapter.Config{
		CallTimeout:        unhurried,
		GuardedCallTimeout: unhurried,
		PatientCallTimeout: unhurried,
		Failures:           failures,
		Cooldown:           cooldown,
	})
}

func newFixtureWith(t *testing.T, cfg redisadapter.Config) *fixture {
	t.Helper()

	server := miniredis.RunT(t)
	proxy, err := netfault.New(server.Addr())
	require.NoError(t, err)
	t.Cleanup(proxy.Close)

	// The client's own timeouts are out of the way, so only the adapter's
	// deadline can end a call to a Redis that does not answer.
	client := redis.NewClient(&redis.Options{
		Addr: proxy.Addr(), ContextTimeoutEnabled: true,
		DialTimeout: unhurried, ReadTimeout: unhurried, WriteTimeout: unhurried,
	})
	t.Cleanup(func() { _ = client.Close() })

	adapter := redisadapter.New(cfg)
	recorder := &sent{}
	client.AddHook(adapter)
	client.AddHook(recorder)
	return &fixture{client: client, proxy: proxy, adapter: adapter, sent: recorder}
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

	t.Run("REST-160 REST-340 a request path call waits tens of milliseconds", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, time.Hour)
		// Connects under the longest deadline: dialling is not what is measured.
		_, err := f.get(t.Context(), redisadapter.CacheInvalidate)
		require.NoError(t, err)

		f.proxy.Blackhole()
		took, err := f.get(t.Context(), redisadapter.RateLimit)

		require.Error(t, err)
		assert.GreaterOrEqual(t, took, callTimeout)
		assert.LessOrEqual(t, f.sent.timeLeft(), callTimeout, "the call was sent with a longer deadline")
	})

	t.Run("REST-160 a guarded call waits the longer deadline", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, time.Hour)
		f.proxy.Blackhole()

		took, err := f.get(t.Context(), redisadapter.SensitiveRateLimit)

		require.Error(t, err)
		assert.GreaterOrEqual(t, took, guardedTimeout)
		assert.LessOrEqual(t, f.sent.timeLeft(), guardedTimeout)
		assert.Greater(t, f.sent.timeLeft(), callTimeout)
	})
}

func TestREST161_TheBreakerOpensAndFailsFast(t *testing.T) {
	t.Parallel()

	t.Run("REST-161 REST-340 an open breaker rejects without calling Redis", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, time.Hour)
		f.proxy.Blackhole()
		f.open(t, redisadapter.RateLimit)
		before := f.sent.count.Load()

		_, err := f.get(t.Context(), redisadapter.RateLimit)

		require.ErrorIs(t, err, redisadapter.ErrUnavailable)
		assert.Equal(t, before, f.sent.count.Load(), "a rejected call was sent to Redis")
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
		f := newAnsweringFixture(t, time.Hour)
		ctx := redisadapter.With(t.Context(), redisadapter.RateLimit)
		require.NoError(t, f.client.LPush(ctx, "list", "a").Err())

		for range 2 * failures {
			require.Error(t, f.client.Get(ctx, "list").Err())
		}

		assert.Equal(t, redisadapter.StateClosed, f.adapter.State(redisadapter.RateLimit))
	})

	t.Run("REST-161 a caller that gives up does not count against Redis", func(t *testing.T) {
		t.Parallel()
		f := newAnsweringFixture(t, time.Hour)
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
		f := newAnsweringFixture(t, cooldown)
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
		f := newAnsweringFixture(t, cooldown)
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

	f := newAnsweringFixture(t, time.Hour)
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
		f := newAnsweringFixture(t, time.Hour)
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

// TestEVT353_BackgroundPublishHasItsOwnBreaker covers a relay whose large batches time out: the
// calls that deny a request when they fail must still be sent.
func TestEVT353_BackgroundPublishHasItsOwnBreaker(t *testing.T) {
	t.Parallel()
	f := newFixture(t, time.Hour)
	f.proxy.Blackhole()

	took, err := f.get(t.Context(), redisadapter.BackgroundPublish)
	require.Error(t, err)
	assert.GreaterOrEqual(t, took, guardedTimeout)

	f.open(t, redisadapter.BackgroundPublish)
	assert.Equal(t, redisadapter.StateOpen, f.adapter.State(redisadapter.BackgroundPublish))
	assert.Equal(t, redisadapter.StateClosed, f.adapter.State(redisadapter.SensitiveRateLimit))
	assert.Equal(t, redisadapter.StateClosed, f.adapter.State(redisadapter.AuthLockout))
}

// poolFixture is a client with a small pool whose calls the test holds at the point where they go to
// Redis. The adapter knows the size of the pool.
type poolFixture struct {
	*fixture

	entered chan struct{}
	leave   chan struct{}
}

type holdKey struct{}

func (f *poolFixture) DialHook(next redis.DialHook) redis.DialHook { return next }

func (f *poolFixture) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if ctx.Value(holdKey{}) != nil {
			// The handshake of a new connection comes through here too, after the call left.
			select {
			case f.entered <- struct{}{}:
				<-f.leave
			case <-f.leave:
			}
		}
		return next(ctx, cmd)
	}
}

func (f *poolFixture) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

const pooled = 3

func newPoolFixture(t *testing.T, cfg redisadapter.Config) *poolFixture {
	t.Helper()
	cfg.Connections = pooled
	f := &poolFixture{fixture: newFixtureWith(t, cfg), entered: make(chan struct{}), leave: make(chan struct{})}
	f.client.AddHook(f)
	return f
}

// fill takes every connection that is not kept and returns what gives them back.
func (f *poolFixture) fill(t *testing.T) (free func()) {
	t.Helper()
	var held conc.WaitGroup
	for range pooled - 1 {
		held.Go(func() { _, _ = f.get(context.WithValue(t.Context(), holdKey{}, true), redisadapter.CacheInvalidate) })
		<-f.entered
	}
	return func() {
		close(f.leave)
		held.Wait()
	}
}

func TestREST490_AWaitForAConnectionIsNoFailureOfRedis(t *testing.T) {
	t.Parallel()

	t.Run("REST-490 calls that find no free connection in time are not sent and leave the breaker closed", func(t *testing.T) {
		t.Parallel()
		f := newPoolFixture(t, redisadapter.Config{
			CallTimeout: callTimeout, GuardedCallTimeout: unhurried, PatientCallTimeout: unhurried, Failures: failures, Cooldown: time.Hour,
		})
		free := f.fill(t)
		before := f.sent.count.Load()

		for range 2 * failures {
			_, err := f.get(t.Context(), redisadapter.RateLimit)
			require.ErrorIs(t, err, redisadapter.ErrBusy)
		}
		_, err := f.client.Pipelined(redisadapter.With(t.Context(), redisadapter.RateLimit), func(p redis.Pipeliner) error {
			p.Get(t.Context(), "k")
			return nil
		})
		require.ErrorIs(t, err, redisadapter.ErrBusy)

		assert.Equal(t, before, f.sent.count.Load(), "a call without a connection was sent")
		assert.Equal(t, redisadapter.StateClosed, f.adapter.State(redisadapter.RateLimit))
		free()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			_, err := f.get(t.Context(), redisadapter.RateLimit)
			assert.NoError(c, err)
		}, 2*time.Second, time.Millisecond)
	})

	t.Run("REST-490 the deadline of a call begins once it has a connection", func(t *testing.T) {
		t.Parallel()
		const deadline = 2 * time.Second
		f := newPoolFixture(t, redisadapter.Config{
			CallTimeout: unhurried, GuardedCallTimeout: deadline, PatientCallTimeout: unhurried, Failures: failures, Cooldown: time.Hour,
		})
		free := f.fill(t)
		var waiting conc.WaitGroup
		waiting.Go(func() {
			_, err := f.get(t.Context(), redisadapter.SensitiveRateLimit)
			assert.NoError(t, err)
		})
		time.Sleep(deadline / 4)
		free()
		waiting.Wait()
		assert.Greater(t, f.sent.timeLeft(), deadline*4/5, "the wait was taken off the deadline")
	})

	t.Run("REST-490 a caller that gives up while it waits is told so", func(t *testing.T) {
		t.Parallel()
		f := newPoolFixture(t, redisadapter.Config{
			CallTimeout: unhurried, GuardedCallTimeout: unhurried, PatientCallTimeout: unhurried, Failures: failures, Cooldown: time.Hour,
		})
		free := f.fill(t)
		defer free()
		ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
		defer cancel()
		_, err := f.get(ctx, redisadapter.RateLimit)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NotErrorIs(t, err, redisadapter.ErrBusy)
	})
}

// TestREST491_WorkerStreamsHaveAConnectionKept covers a process whose other calls use every
// connection: a worker that connects must not be refused for that.
func TestREST491_WorkerStreamsHaveAConnectionKept(t *testing.T) {
	t.Parallel()
	f := newPoolFixture(t, redisadapter.Config{
		CallTimeout: callTimeout, GuardedCallTimeout: guardedTimeout, PatientCallTimeout: unhurried, Failures: failures, Cooldown: time.Hour,
	})
	free := f.fill(t)
	defer free()

	for range 2 * pooled {
		_, err := f.get(t.Context(), redisadapter.ConnectionLimit)
		require.NoError(t, err)
	}
	_, err := f.get(t.Context(), redisadapter.SensitiveRateLimit)
	require.ErrorIs(t, err, redisadapter.ErrBusy)
}
