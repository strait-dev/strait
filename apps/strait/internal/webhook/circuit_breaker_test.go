package webhook

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHashURL_UsesSHA256Hex(t *testing.T) {
	t.Parallel()

	raw := "org-1\x00https://hooks.example.com/webhook"
	wantSum := sha256.Sum256([]byte(raw))
	want := hex.EncodeToString(wantSum[:])

	got := hashURL(raw)
	require.Equal(t, want, got)
	require.Len(t, got, 64)
}

func TestEVT128_CircuitBreakerSharedKeyIsHashed(t *testing.T) {
	t.Parallel()

	raw := "org:o1|https://hooks.example.com/webhook?token=secret"

	require.Equal(t, webhookCircuitOpenPrefix+hashURL(raw), openKey(raw))
	require.NotContains(t, openKey(raw), "secret")
}

func BenchmarkHashURL(b *testing.B) {
	raw := "org-1\x00https://hooks.example.com/webhook"

	b.ReportAllocs()
	for b.Loop() {
		if hashURL(raw) == "" {
			b.Fatal("hashURL returned empty hash")
		}
	}
}

// BenchmarkCircuitBreaker measures the two calls every delivery to a healthy
// endpoint makes.
func BenchmarkCircuitBreaker(b *testing.B) {
	mr := miniredis.RunT(b)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b.Cleanup(func() { _ = client.Close() })
	trips := &countingRedisHook{}
	client.AddHook(trips)
	cb := NewRedisWebhookCircuitBreaker(client, true)
	ctx := context.Background()
	key := "project:p1|https://hooks.example.com/webhook"

	b.ReportAllocs()
	for b.Loop() {
		ok, err := cb.CanDeliver(ctx, key)
		if err != nil || !ok {
			b.Fatal("healthy endpoint refused")
		}
		cb.RecordSuccess(ctx, key)
	}
	b.ReportMetric(float64(trips.count.Load())/float64(b.N), "redis-rt/op")
}

// countingRedisHook counts round trips: a pipeline is one. The handshake of a
// new connection also passes through the hooks and is not counted.
type countingRedisHook struct {
	count atomic.Int64
}

func (h *countingRedisHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *countingRedisHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.record(cmd)
		return next(ctx, cmd)
	}
}

func (h *countingRedisHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.record(cmds[0])
		return next(ctx, cmds)
	}
}

func (h *countingRedisHook) record(first redis.Cmder) {
	if name := first.Name(); name != "hello" && name != "client" {
		h.count.Add(1)
	}
}

// breakerClock is a settable clock shared by breakers and the test.
type breakerClock struct {
	mu  sync.Mutex
	now time.Time
}

func newBreakerClock() *breakerClock {
	return &breakerClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
}

func (c *breakerClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *breakerClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newTestBreaker(clock *breakerClock, opts ...RedisWebhookCircuitBreakerOption) *RedisWebhookCircuitBreaker {
	cb := NewRedisWebhookCircuitBreaker(nil, true, opts...)
	cb.now = clock.Now
	return cb
}

func allowed(t *testing.T, cb *RedisWebhookCircuitBreaker, key string) bool {
	t.Helper()
	ok, err := cb.CanDeliver(context.Background(), key)
	require.NoError(t, err)
	return ok
}

func failTimes(cb *RedisWebhookCircuitBreaker, key string, n int) {
	for range n {
		cb.RecordFailure(context.Background(), key)
	}
}

const breakerTestKey = "project:p1|https://example.com/webhook"

func TestEVT123_BreakerOpensAtThreshold(t *testing.T) {
	t.Parallel()

	t.Run("EVT-123 four failures stay closed and the fifth opens for the open period", func(t *testing.T) {
		t.Parallel()
		clock := newBreakerClock()
		cb := newTestBreaker(clock)

		failTimes(cb, breakerTestKey, 4)
		assert.True(t, allowed(t, cb, breakerTestKey))

		failTimes(cb, breakerTestKey, 1)
		assert.False(t, allowed(t, cb, breakerTestKey))
		assert.Equal(t, time.Minute, cb.OpenFor(breakerTestKey))

		clock.Advance(time.Minute - time.Millisecond)
		assert.False(t, allowed(t, cb, breakerTestKey))
	})

	t.Run("EVT-123 a failed probe opens the breaker for another period", func(t *testing.T) {
		t.Parallel()
		clock := newBreakerClock()
		cb := newTestBreaker(clock, WithWebhookCircuitBreakerThreshold(2))
		failTimes(cb, breakerTestKey, 2)
		clock.Advance(time.Minute)
		require.True(t, allowed(t, cb, breakerTestKey), "the probe goes out")

		failTimes(cb, breakerTestKey, 1)

		assert.False(t, allowed(t, cb, breakerTestKey))
		assert.Equal(t, time.Minute, cb.OpenFor(breakerTestKey))
	})

	t.Run("EVT-123 a failure that arrives while open does not extend the period", func(t *testing.T) {
		t.Parallel()
		clock := newBreakerClock()
		cb := newTestBreaker(clock, WithWebhookCircuitBreakerThreshold(1))
		failTimes(cb, breakerTestKey, 1)
		clock.Advance(40 * time.Second)

		failTimes(cb, breakerTestKey, 1)

		assert.Equal(t, 20*time.Second, cb.OpenFor(breakerTestKey))
	})
}

func TestEVT124_BreakerFailureWindow(t *testing.T) {
	t.Parallel()

	t.Run("EVT-124 failures older than the window no longer count", func(t *testing.T) {
		t.Parallel()
		clock := newBreakerClock()
		cb := newTestBreaker(clock)
		failTimes(cb, breakerTestKey, 4)
		clock.Advance(2 * time.Minute)

		failTimes(cb, breakerTestKey, 1)

		assert.True(t, allowed(t, cb, breakerTestKey))
	})

	t.Run("EVT-124 a failure exactly one window old is dropped", func(t *testing.T) {
		t.Parallel()
		clock := newBreakerClock()
		cb := newTestBreaker(clock, WithWebhookCircuitBreakerThreshold(2))
		failTimes(cb, breakerTestKey, 1)
		clock.Advance(time.Minute)

		failTimes(cb, breakerTestKey, 1)

		assert.True(t, allowed(t, cb, breakerTestKey))
	})
}

func TestEVT125_BreakerClosesOnSuccess(t *testing.T) {
	t.Parallel()

	t.Run("EVT-125 a success resets the failure count", func(t *testing.T) {
		t.Parallel()
		cb := newTestBreaker(newBreakerClock())
		failTimes(cb, breakerTestKey, 4)
		cb.RecordSuccess(context.Background(), breakerTestKey)

		failTimes(cb, breakerTestKey, 4)

		assert.True(t, allowed(t, cb, breakerTestKey))
	})

	t.Run("EVT-125 a late success closes an open breaker", func(t *testing.T) {
		t.Parallel()
		cb := newTestBreaker(newBreakerClock(), WithWebhookCircuitBreakerThreshold(1))
		failTimes(cb, breakerTestKey, 1)

		cb.RecordSuccess(context.Background(), breakerTestKey)

		assert.True(t, allowed(t, cb, breakerTestKey))
		assert.Zero(t, cb.OpenFor(breakerTestKey))
	})

	t.Run("EVT-125 a successful probe closes the breaker for every delivery", func(t *testing.T) {
		t.Parallel()
		clock := newBreakerClock()
		cb := newTestBreaker(clock, WithWebhookCircuitBreakerThreshold(1))
		failTimes(cb, breakerTestKey, 1)
		clock.Advance(time.Minute)
		require.True(t, allowed(t, cb, breakerTestKey))

		cb.RecordSuccess(context.Background(), breakerTestKey)

		assert.True(t, allowed(t, cb, breakerTestKey))
		assert.True(t, allowed(t, cb, breakerTestKey))
	})

	t.Run("EVT-125 a probe answered with a client error closes the breaker", func(t *testing.T) {
		t.Parallel()
		clock := newBreakerClock()
		cb := newTestBreaker(clock, WithWebhookCircuitBreakerThreshold(1))
		failTimes(cb, breakerTestKey, 1)
		clock.Advance(time.Minute)
		require.True(t, allowed(t, cb, breakerTestKey))

		cb.Reachable(context.Background(), breakerTestKey)

		assert.True(t, allowed(t, cb, breakerTestKey))
		assert.True(t, allowed(t, cb, breakerTestKey))
	})

	t.Run("EVT-125 a client error on a closed breaker keeps the failure count", func(t *testing.T) {
		t.Parallel()
		cb := newTestBreaker(newBreakerClock())
		failTimes(cb, breakerTestKey, 4)

		cb.Reachable(context.Background(), breakerTestKey)
		failTimes(cb, breakerTestKey, 1)

		assert.False(t, allowed(t, cb, breakerTestKey))
	})
}

func TestEVT126_BreakerHalfOpenSendsOneProbe(t *testing.T) {
	t.Parallel()

	halfOpen := func(t *testing.T) (*RedisWebhookCircuitBreaker, *breakerClock) {
		t.Helper()
		clock := newBreakerClock()
		cb := newTestBreaker(clock, WithWebhookCircuitBreakerThreshold(1))
		failTimes(cb, breakerTestKey, 1)
		clock.Advance(time.Minute)
		return cb, clock
	}

	t.Run("EVT-126 after the open period only one delivery goes out", func(t *testing.T) {
		t.Parallel()
		cb, _ := halfOpen(t)

		var passed atomic.Int32
		var wg sync.WaitGroup
		for range 50 {
			wg.Go(func() {
				if ok, err := cb.CanDeliver(context.Background(), breakerTestKey); err == nil && ok {
					passed.Add(1)
				}
			})
		}
		wg.Wait()

		assert.EqualValues(t, 1, passed.Load())
	})

	t.Run("EVT-126 a probe with a neutral outcome frees the probe slot", func(t *testing.T) {
		t.Parallel()
		cb, _ := halfOpen(t)
		require.True(t, allowed(t, cb, breakerTestKey))
		require.False(t, allowed(t, cb, breakerTestKey))

		cb.Release(context.Background(), breakerTestKey)

		assert.True(t, allowed(t, cb, breakerTestKey), "the next delivery probes")
		assert.False(t, allowed(t, cb, breakerTestKey))
	})

	t.Run("EVT-126 a probe that never reports is replaced after its deadline", func(t *testing.T) {
		t.Parallel()
		cb, clock := halfOpen(t)
		require.True(t, allowed(t, cb, breakerTestKey))
		clock.Advance(webhookCircuitProbeDeadline - time.Millisecond)
		require.False(t, allowed(t, cb, breakerTestKey))

		clock.Advance(time.Millisecond)

		assert.True(t, allowed(t, cb, breakerTestKey))
	})
}

func TestEVT127_BreakerIsPerKey(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		other string
	}{
		{name: "EVT-127 another endpoint of the same tenant keeps delivering", other: "project:p1|https://example.com/b"},
		{name: "EVT-128 another tenant with the same URL keeps delivering", other: "project:p2|https://example.com/webhook"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cb := newTestBreaker(newBreakerClock(), WithWebhookCircuitBreakerThreshold(1))

			failTimes(cb, breakerTestKey, 1)

			assert.False(t, allowed(t, cb, breakerTestKey))
			assert.True(t, allowed(t, cb, tc.other))
		})
	}
}

// sharedBreakers returns two breakers, one per node, on one Redis.
func sharedBreakers(t *testing.T, clock *breakerClock) (a, b *RedisWebhookCircuitBreaker, mr *miniredis.Miniredis, trips *countingRedisHook) {
	t.Helper()
	mr = miniredis.RunT(t)
	trips = &countingRedisHook{}
	node := func(hook redis.Hook) *RedisWebhookCircuitBreaker {
		client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		t.Cleanup(func() { _ = client.Close() })
		if hook != nil {
			client.AddHook(hook)
		}
		cb := NewRedisWebhookCircuitBreaker(client, true, WithWebhookCircuitBreakerThreshold(2))
		cb.now = clock.Now
		return cb
	}
	return node(nil), node(trips), mr, trips
}

func TestEVT129_BreakerOpenStateIsShared(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("EVT-129 a node learns that another node opened the breaker", func(t *testing.T) {
		t.Parallel()
		clock := newBreakerClock()
		a, b, mr, _ := sharedBreakers(t, clock)
		failTimes(a, breakerTestKey, 2)
		require.Equal(t, time.Minute, mr.TTL(openKey(breakerTestKey)))

		b.Sync(ctx, []string{breakerTestKey, "project:p1|https://example.com/healthy"})

		assert.False(t, allowed(t, b, breakerTestKey))
		assert.True(t, allowed(t, b, "project:p1|https://example.com/healthy"))
	})

	t.Run("EVT-129 one round trip reads every key of a claim and fresh keys are not read again", func(t *testing.T) {
		t.Parallel()
		clock := newBreakerClock()
		_, b, _, trips := sharedBreakers(t, clock)
		keys := make([]string, 0, 40)
		for i := range 40 {
			keys = append(keys, fmt.Sprintf("project:p1|https://example.com/%d", i%20))
		}

		b.Sync(ctx, keys)
		b.Sync(ctx, keys)
		assert.EqualValues(t, 1, trips.count.Load())

		clock.Advance(webhookCircuitSyncInterval)
		b.Sync(ctx, keys)
		assert.EqualValues(t, 2, trips.count.Load())
	})

	t.Run("EVT-129 a delivery to a healthy endpoint makes no round trip", func(t *testing.T) {
		t.Parallel()
		_, b, _, trips := sharedBreakers(t, newBreakerClock())

		require.True(t, allowed(t, b, breakerTestKey))
		b.RecordSuccess(ctx, breakerTestKey)
		failTimes(b, breakerTestKey, 1)

		assert.Zero(t, trips.count.Load())
	})

	t.Run("EVT-129 a node that recovers removes the shared open state", func(t *testing.T) {
		t.Parallel()
		a, b, mr, _ := sharedBreakers(t, newBreakerClock())
		failTimes(a, breakerTestKey, 2)

		a.RecordSuccess(ctx, breakerTestKey)

		assert.False(t, mr.Exists(openKey(breakerTestKey)))
		b.Sync(ctx, []string{breakerTestKey})
		assert.True(t, allowed(t, b, breakerTestKey))
	})

	t.Run("EVT-129 a learned open breaker half-opens when the shared state expires", func(t *testing.T) {
		t.Parallel()
		clock := newBreakerClock()
		a, b, mr, _ := sharedBreakers(t, clock)
		failTimes(a, breakerTestKey, 2)
		mr.FastForward(45 * time.Second)
		clock.Advance(45 * time.Second)
		b.Sync(ctx, []string{breakerTestKey})
		require.Equal(t, 15*time.Second, b.OpenFor(breakerTestKey))

		clock.Advance(15 * time.Second)

		assert.True(t, allowed(t, b, breakerTestKey), "probe")
		assert.False(t, allowed(t, b, breakerTestKey))
	})
}

func TestEVT130_BreakerWorksWithoutItsStore(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("EVT-130 a node still opens its own breaker when Redis is down", func(t *testing.T) {
		t.Parallel()
		cb := NewRedisWebhookCircuitBreaker(trigDownRedis(t), true, WithWebhookCircuitBreakerThreshold(1))

		cb.Sync(ctx, []string{breakerTestKey})
		require.True(t, allowed(t, cb, breakerTestKey), "failing open: the store says nothing")

		failTimes(cb, breakerTestKey, 1)
		assert.False(t, allowed(t, cb, breakerTestKey))
		cb.RecordSuccess(ctx, breakerTestKey)
		assert.True(t, allowed(t, cb, breakerTestKey))
	})

	t.Run("EVT-130 after a failed read the store is left alone for a while", func(t *testing.T) {
		t.Parallel()
		clock := newBreakerClock()
		client := trigDownRedis(t)
		trips := &countingRedisHook{}
		client.AddHook(trips)
		cb := NewRedisWebhookCircuitBreaker(client, true)
		cb.now = clock.Now

		cb.Sync(ctx, []string{"a"})
		cb.Sync(ctx, []string{"b"})
		assert.EqualValues(t, 1, trips.count.Load())

		clock.Advance(webhookCircuitStoreBackoff)
		cb.Sync(ctx, []string{"c"})
		assert.EqualValues(t, 2, trips.count.Load())
	})
}

func TestEVT130_BreakerDisabledOrWithoutKey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	cases := []struct {
		name    string
		enabled bool
		key     string
	}{
		{name: "EVT-130 a disabled breaker allows everything and never reads the store", enabled: false, key: breakerTestKey},
		{name: "EVT-130 an empty URL is not tracked", enabled: true, key: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mr := miniredis.RunT(t)
			client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			trips := &countingRedisHook{}
			client.AddHook(trips)
			cb := NewRedisWebhookCircuitBreaker(client, tc.enabled, WithWebhookCircuitBreakerThreshold(1))

			cb.Sync(ctx, []string{tc.key})
			failTimes(cb, tc.key, 3)
			cb.Release(ctx, tc.key)
			cb.Reachable(ctx, tc.key)
			cb.RecordSuccess(ctx, tc.key)

			assert.True(t, allowed(t, cb, tc.key))
			assert.Zero(t, cb.OpenFor(tc.key))
			assert.Zero(t, trips.count.Load())
		})
	}
}

func TestEVT127_BreakerForgetsIdleEndpoints(t *testing.T) {
	t.Parallel()
	clock := newBreakerClock()
	cb := newTestBreaker(clock, WithWebhookCircuitBreakerThreshold(2))
	for i := range 100 {
		failTimes(cb, fmt.Sprintf("idle-%d", i), 1)
	}
	failTimes(cb, "open", 2)

	clock.Advance(webhookCircuitIdleAfter)
	failTimes(cb, "busy", 1)

	cb.mu.Lock()
	defer cb.mu.Unlock()
	assert.Len(t, cb.endpoints, 1, "only the endpoint just used is kept")
}

func TestWithWebhookCircuitBreakerOptions(t *testing.T) {
	t.Parallel()

	t.Run("EVT-123 the defaults are five failures in a minute and one minute open", func(t *testing.T) {
		t.Parallel()
		cb := NewRedisWebhookCircuitBreaker(nil, true,
			WithWebhookCircuitBreakerThreshold(0),
			WithWebhookCircuitBreakerWindow(0),
			WithWebhookCircuitBreakerOpenDuration(-time.Second),
		)

		assert.Equal(t, defaultWebhookFailureThreshold, cb.failureThreshold)
		assert.Equal(t, defaultWebhookFailureWindow, cb.failureWindow)
		assert.Equal(t, defaultWebhookOpenDuration, cb.openDuration)
	})

	t.Run("EVT-123 the open period is configurable", func(t *testing.T) {
		t.Parallel()
		cb := NewRedisWebhookCircuitBreaker(nil, true, WithWebhookCircuitBreakerOpenDuration(5*time.Minute))

		assert.Equal(t, 5*time.Minute, cb.openDuration)
	})
}

func TestRedisWebhookCircuitBreaker_EndpointCounts(t *testing.T) {
	t.Parallel()

	t.Run("OBS-058 counts open and half-open endpoints, never closed ones", func(t *testing.T) {
		t.Parallel()
		clock := newBreakerClock()
		cb := newTestBreaker(clock, WithWebhookCircuitBreakerThreshold(2), WithWebhookCircuitBreakerOpenDuration(time.Minute))
		counts := func() []int64 {
			open, halfOpen := cb.EndpointCounts()
			return []int64{open, halfOpen}
		}

		failTimes(cb, "https://failing-once.example.com", 1)
		assert.Equal(t, []int64{0, 0}, counts())

		failTimes(cb, "https://a.example.com", 2)
		failTimes(cb, "https://b.example.com", 2)
		assert.Equal(t, []int64{2, 0}, counts())

		clock.Advance(2 * time.Minute)
		assert.Equal(t, []int64{0, 2}, counts())

		cb.RecordSuccess(context.Background(), "https://a.example.com")
		assert.Equal(t, []int64{0, 1}, counts())
	})
}
