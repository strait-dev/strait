package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcache "strait/internal/cache"
	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/testutil/netfault"
	"strait/internal/testutil/tasks"
)

type loadResult struct {
	requests, succeeded int
	p50, p99, max       time.Duration
	// settled is the slowest request once one for each caller and one more are left out.
	settled time.Duration
}

// driveLoad sends requests from workers concurrent callers for the duration.
func driveLoad(t *testing.T, handler http.Handler, request func() *http.Request, workers int, duration time.Duration) loadResult {
	t.Helper()
	var (
		mu        sync.Mutex
		latencies []time.Duration
		succeeded int
	)
	wg := tasks.New(t)
	stop := time.Now().Add(duration)
	for range workers {
		wg.Go(func() {
			for time.Now().Before(stop) {
				recorder := httptest.NewRecorder()
				started := time.Now()
				handler.ServeHTTP(recorder, request())
				elapsed := time.Since(started)
				mu.Lock()
				latencies = append(latencies, elapsed)
				if recorder.Code >= 200 && recorder.Code < 300 {
					succeeded++
				}
				mu.Unlock()
				time.Sleep(5 * time.Millisecond)
			}
		})
	}
	wg.Wait()
	slices.Sort(latencies)
	n := len(latencies)
	return loadResult{
		requests: n, succeeded: succeeded,
		p50: latencies[n/2], p99: latencies[n*99/100], max: latencies[n-1],
		settled: latencies[max(n-2-workers, 0)],
	}
}

func faultClient(t *testing.T, addr string) *redis.Client {
	t.Helper()
	client, err := pubsub.NewRedisClient("redis://"+addr, "", nil, pubsub.RedisPoolOptions{PoolSize: 30})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	asInProduction(client)
	return client
}

// TestREST171_RequestsAreServedWhileRedisIsBlackholed drives authenticated
// requests, which pass the auth lockout, the key cache and the project rate
// limit, through a Redis that accepts bytes and never answers. It does not run
// in parallel: the first requests of an outage wait out a read timeout, and the
// p99 bound holds only while they stay under one request in a hundred.
//
//nolint:paralleltest // other tests take throughput, which puts those first requests inside the p99
func TestREST171_RequestsAreServedWhileRedisIsBlackholed(t *testing.T) {
	proxy, err := netfault.New(miniredis.RunT(t).Addr())
	require.NoError(t, err)
	t.Cleanup(proxy.Close)
	client := faultClient(t, proxy.Addr())

	rawKey := "strait_" + strings.Repeat("ab", 32)
	server := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:              "test-secret-value",
			JWTSigningKey:               testJWTSigningKey,
			DefaultAPIKeyRateLimit:      1_000_000,
			DefaultAPIKeyRateWindowSecs: 60,
			APIKeyCacheTTL:              time.Minute,
		},
		Store: &APIStoreMock{
			GetAPIKeyByHashFunc: func(context.Context, string) (*domain.APIKey, error) {
				return &domain.APIKey{ID: "key-1", ProjectID: "proj-1", Scopes: []string{domain.PermissionAll}}, nil
			},
			TouchAPIKeyLastUsedFunc: func(context.Context, string) error { return nil },
			QueueStatsFunc: func(context.Context) (*store.QueueStats, error) {
				return &store.QueueStats{}, nil
			},
		},
		Queue:       &mockQueue{},
		RedisClient: client,
	})
	closeOnCleanup(t, server)
	request := func() *http.Request {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/stats", nil)
		r.Header.Set("Authorization", "Bearer "+rawKey)
		return r
	}

	healthy := driveLoad(t, server, request, 32, time.Second)
	proxy.Blackhole()
	// Longer than the read timeout, which the first requests of an outage wait
	// on the login lockout.
	blackholed := driveLoad(t, server, request, 32, 6*time.Second)

	for phase, r := range map[string]loadResult{"healthy": healthy, "blackholed": blackholed} {
		t.Logf("REST-171 %s: %d requests, %d 2xx, p50 %s, p99 %s, max %s", phase, r.requests, r.succeeded, r.p50, r.p99, r.max)
	}
	require.Equal(t, healthy.requests, healthy.succeeded)
	assert.Equal(t, blackholed.requests, blackholed.succeeded, "REST-171: a Redis outage refused requests")
	// The first request of each caller waits, and then one probe of the breaker. That is a count and
	// not a p99, because on a busy machine they are more than one request in a hundred.
	assert.Less(t, blackholed.settled, time.Second, "REST-171: more requests waited for Redis than the first of each caller and one probe")
}

// TestEVT267_ABlackholedNodeInvalidatesAfterRecovery runs the cache bus of one
// node through a network fault while another node keeps publishing.
func TestEVT267_ABlackholedNodeInvalidatesAfterRecovery(t *testing.T) {
	t.Parallel()
	redisServer := miniredis.RunT(t)
	proxy, err := netfault.New(redisServer.Addr())
	require.NoError(t, err)
	t.Cleanup(proxy.Close)

	isolated := pubsub.NewRedisPublisher(faultClient(t, proxy.Addr()))
	t.Cleanup(func() { _ = isolated.Close() })
	other := straitcache.NewBus(pubsub.NewRedisPublisher(faultClient(t, redisServer.Addr())), straitcache.BusConfig{Origin: "node-a"})

	tier := straitcache.NewTier[string, string](straitcache.TierConfig[string, string]{Name: "jobs", TTL: time.Hour})
	t.Cleanup(tier.Stop)
	registry := straitcache.NewRegistry(straitcache.RegistryConfig{Origin: "node-b"})
	registry.Register("jobs", straitcache.StringTierHandler[string]{Tier: tier})
	bus := straitcache.NewBus(isolated, straitcache.BusConfig{Origin: "node-b"})
	ctx, cancel := context.WithCancel(t.Context())
	wg := tasks.New(t)
	wg.Go(func() { assert.NoError(t, bus.Run(ctx, registry)) })
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})

	// cache puts a value in the node's memory; invalidated publishes from the
	// other node and reports whether the value is gone.
	cache := func() {
		require.NoError(t, tier.Set(ctx, "job-1", "v1", 1))
	}
	gone := func() bool {
		_, present := tier.GetIfPresent("job-1")
		return !present
	}
	invalidated := func() bool {
		require.NoError(t, other.PublishInvalidate(ctx, "jobs", "job-1", 2))
		return gone()
	}
	cache()
	require.Eventually(t, invalidated, 5*time.Second, 50*time.Millisecond, "the bus never subscribed")
	// Let the invalidations of the warm up arrive before caching again.
	time.Sleep(200 * time.Millisecond)

	proxy.Blackhole()
	cache()
	require.NoError(t, other.PublishInvalidate(ctx, "jobs", "job-1", 3))
	time.Sleep(6 * time.Second)
	require.False(t, gone(), "the invalidation reached a node it could not reach")

	proxy.Heal()
	healed := time.Now()
	require.Eventually(t, gone, 15*time.Second, 10*time.Millisecond,
		"EVT-267: the value the lost invalidation replaced is still served")
	t.Logf("EVT-267 stale entry dropped %s after the network healed", time.Since(healed))

	cache()
	require.Eventually(t, invalidated, 5*time.Second, 50*time.Millisecond,
		"EVT-267: invalidations do not arrive after recovery")
}
