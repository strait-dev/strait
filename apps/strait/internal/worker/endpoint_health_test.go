package worker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func unhealthyScore(endpointKey string) *domain.EndpointHealthScore {
	return &domain.EndpointHealthScore{
		EndpointURL:  endpointKey,
		HealthScore:  8,
		SuccessRate:  0.05,
		TimeoutRate:  0.95,
		LatencyScore: 0.05,
		UpdatedAt:    time.Now(),
	}
}

func newHealthGuardExecutor(t *testing.T, store *mockExecutorStore, client *http.Client) *Executor {
	t.Helper()
	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey:         testRunTokenKey,
		Pool:                  NewPool(2),
		Queue:                 &mockExecQueue{},
		Store:                 store,
		PollInterval:          time.Millisecond,
		HeartbeatInterval:     time.Hour,
		HTTPClient:            client,
		EndpointGuardCacheTTL: time.Minute,
	})
	t.Cleanup(func() { _ = exec.pool.Shutdown(context.Background()) })
	return exec
}

func TestDISP126_UnhealthyEndpointWaitsAndRecovers(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	t.Run("DISP-126 a run for an unhealthy endpoint is snoozed with a retry time and sends no call", func(t *testing.T) {
		t.Parallel()
		before := hits.Load()

		store := &mockExecutorStore{}
		store.getJobFn = func(context.Context, string) (*domain.Job, error) { return testJob(server.URL, 3, 5), nil }
		store.getEndpointHealthScoreFn = func(_ context.Context, key string) (*domain.EndpointHealthScore, error) {
			return unhealthyScore(key), nil
		}
		exec := newHealthGuardExecutor(t, store, server.Client())

		run := testRun(1)
		exec.execute(context.Background(), run)

		assert.Equal(t, before, hits.Load(), "no call may reach an unhealthy endpoint")
		calls := store.statusUpdates()
		require.Len(t, calls, 1)
		assert.Equal(t, domain.RunStateRunning, calls[0].from)
		assert.Equal(t, domain.RunStateWaiting, calls[0].to)
		scheduled := store.scheduleRetries()
		require.Len(t, scheduled, 1)
		assert.True(t, scheduled[0].at.After(time.Now()), "the snoozed run waits for a retry time")
	})

	t.Run("DISP-126 the probe call is admitted, completes the run, and reopens the endpoint", func(t *testing.T) {
		t.Parallel()
		before := hits.Load()

		var probes atomic.Int32
		store := &mockExecutorStore{}
		store.getJobFn = func(context.Context, string) (*domain.Job, error) {
			job := testJob(server.URL, 3, 5)
			job.MaxConcurrency = 2 // a throttled score of zero would leave no slot
			return job, nil
		}
		store.getEndpointHealthScoreFn = func(_ context.Context, key string) (*domain.EndpointHealthScore, error) {
			return unhealthyScore(key), nil
		}
		store.claimHealthProbeFn = func(context.Context, string, time.Duration) (bool, error) {
			probes.Add(1)
			return true, nil
		}
		exec := newHealthGuardExecutor(t, store, server.Client())

		run := testRun(1)
		exec.execute(context.Background(), run)

		assert.EqualValues(t, 1, probes.Load())
		assert.Equal(t, before+1, hits.Load(), "the probe reaches the endpoint")
		var completed bool
		for _, call := range store.statusUpdates() {
			if call.to == domain.RunStateCompleted {
				completed = true
			}
		}
		assert.True(t, completed, "the probe run completes")
		assert.NotEmpty(t, store.healthResults(), "the probe result is recorded against the endpoint")
	})
}

func TestDISP125_HealthStoreFailureFailsOpen(t *testing.T) {
	t.Parallel()

	cases := map[string]func(*mockExecutorStore){
		"the score read fails": func(s *mockExecutorStore) {
			s.getEndpointHealthScoreFn = func(context.Context, string) (*domain.EndpointHealthScore, error) {
				return nil, errors.New("health store down")
			}
		},
		"the probe claim fails": func(s *mockExecutorStore) {
			s.getEndpointHealthScoreFn = func(_ context.Context, key string) (*domain.EndpointHealthScore, error) {
				return unhealthyScore(key), nil
			}
			s.claimHealthProbeFn = func(context.Context, string, time.Duration) (bool, error) {
				return false, errors.New("health store down")
			}
		},
	}
	for name, arrange := range cases {
		t.Run("DISP-125 "+name+": warning logged, call proceeds", func(t *testing.T) {
			t.Parallel()

			var hits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				hits.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)

			store := &mockExecutorStore{}
			store.getJobFn = func(context.Context, string) (*domain.Job, error) { return testJob(server.URL, 3, 5), nil }
			arrange(store)
			exec := newHealthGuardExecutor(t, store, server.Client())

			exec.execute(context.Background(), testRun(1))

			assert.EqualValues(t, 1, hits.Load(), "an unreadable health score must not stop the call")
			for _, call := range store.statusUpdates() {
				assert.NotEqual(t, domain.RunStateQueued, call.to, "the run must not be snoozed")
			}
		})
	}
}

func TestDISP127_GuardDecisionCache(t *testing.T) {
	t.Parallel()

	t.Run("DISP-127 a denial is never cached: the next call asks the stores again", func(t *testing.T) {
		t.Parallel()
		var circuitReads, healthReads atomic.Int32
		store := &mockExecutorStore{}
		store.canDispatchFn = func(context.Context, string, time.Time) (bool, *time.Time, error) {
			circuitReads.Add(1)
			retry := time.Now().Add(time.Minute)
			return false, &retry, nil
		}
		store.getEndpointHealthScoreFn = func(_ context.Context, key string) (*domain.EndpointHealthScore, error) {
			healthReads.Add(1)
			return &domain.EndpointHealthScore{EndpointURL: key, HealthScore: 100}, nil
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: store, EndpointGuardCacheTTL: time.Minute})
		job := testJob("https://example.com/dispatch", 3, 30)

		first := exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{})
		second := exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{})

		assert.False(t, first.circuitAllowed)
		assert.False(t, second.circuitAllowed)
		assert.EqualValues(t, 2, circuitReads.Load())
		assert.EqualValues(t, 2, healthReads.Load())
	})

	t.Run("DISP-127 an unhealthy answer is never cached", func(t *testing.T) {
		t.Parallel()
		var healthReads atomic.Int32
		store := &mockExecutorStore{}
		store.getEndpointHealthScoreFn = func(_ context.Context, key string) (*domain.EndpointHealthScore, error) {
			healthReads.Add(1)
			return unhealthyScore(key), nil
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: store, EndpointGuardCacheTTL: time.Minute})
		job := testJob("https://example.com/dispatch", 3, 30)

		first := exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{})
		second := exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{})

		assert.False(t, first.healthAllowed)
		assert.False(t, second.healthAllowed)
		assert.EqualValues(t, 2, healthReads.Load())
	})

	t.Run("DISP-127 an admitted probe is never cached, so it is the only call let through", func(t *testing.T) {
		t.Parallel()
		var claims atomic.Int32
		store := &mockExecutorStore{}
		store.getEndpointHealthScoreFn = func(_ context.Context, key string) (*domain.EndpointHealthScore, error) {
			return unhealthyScore(key), nil
		}
		store.claimHealthProbeFn = func(context.Context, string, time.Duration) (bool, error) {
			return claims.Add(1) == 1, nil // the first caller wins the claim
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: store, EndpointGuardCacheTTL: time.Minute})
		job := testJob("https://example.com/dispatch", 3, 30)

		first := exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{})
		second := exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{})

		assert.True(t, first.healthAllowed)
		assert.True(t, first.healthProbe)
		assert.False(t, second.healthAllowed, "a second caller must not ride on the probe's allow")
		assert.EqualValues(t, 2, claims.Load())
	})

	t.Run("DISP-127 an allow is reused within the ttl and expires after it", func(t *testing.T) {
		t.Parallel()
		var healthReads atomic.Int32
		store := &mockExecutorStore{}
		store.getEndpointHealthScoreFn = func(_ context.Context, key string) (*domain.EndpointHealthScore, error) {
			healthReads.Add(1)
			return &domain.EndpointHealthScore{EndpointURL: key, HealthScore: 100}, nil
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: store, EndpointGuardCacheTTL: 40 * time.Millisecond})
		job := testJob("https://example.com/dispatch", 3, 30)

		exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{})
		exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{})
		assert.EqualValues(t, 1, healthReads.Load(), "second call inside the ttl is served from the cache")

		time.Sleep(80 * time.Millisecond)
		exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{})
		assert.EqualValues(t, 2, healthReads.Load(), "the entry expires")
	})
}

func TestHealthScorerProbe(t *testing.T) {
	t.Parallel()
	const url = "https://down.example.com/hook"

	driveUnhealthy := func(t *testing.T, hs *HealthScorer) {
		t.Helper()
		for range 60 {
			_, err := hs.RecordResult(context.Background(), DispatchResult{EndpointURL: url, Success: false, JobTimeoutMs: 1000})
			require.NoError(t, err)
		}
		_, allowed, err := hs.CheckHealth(context.Background(), url)
		require.NoError(t, err)
		require.False(t, allowed, "the endpoint must be unhealthy before the probe")
	}

	t.Run("strait-v2-plan#14 an unhealthy endpoint admits exactly one probe per cooldown", func(t *testing.T) {
		t.Parallel()
		store := newMockHealthScoreStore()
		hs := NewHealthScorer(store, WithHealthProbeCooldown(time.Hour))
		driveUnhealthy(t, hs)

		claimed, err := hs.ClaimProbe(context.Background(), url)
		require.NoError(t, err)
		assert.False(t, claimed, "inside the cooldown nothing is admitted")

		store.mu.Lock()
		store.scores[url].UpdatedAt = time.Now().Add(-2 * time.Hour)
		store.mu.Unlock()

		first, err := hs.ClaimProbe(context.Background(), url)
		require.NoError(t, err)
		second, err := hs.ClaimProbe(context.Background(), url)
		require.NoError(t, err)
		assert.True(t, first, "after the cooldown one probe is admitted")
		assert.False(t, second, "and only one")
	})

	t.Run("strait-v2-plan#14 a successful probe reopens the endpoint as degraded and it recovers", func(t *testing.T) {
		t.Parallel()
		store := newMockHealthScoreStore()
		hs := NewHealthScorer(store, WithHealthProbeCooldown(time.Hour))
		driveUnhealthy(t, hs)

		score, err := hs.RecordResult(context.Background(), DispatchResult{EndpointURL: url, Success: true, LatencyMs: 10, JobTimeoutMs: 1000})
		require.NoError(t, err)
		assert.GreaterOrEqual(t, score.HealthScore, healthScoreUnhealthy)

		_, allowed, err := hs.CheckHealth(context.Background(), url)
		require.NoError(t, err)
		assert.True(t, allowed, "one answer from the endpoint reopens it")
		assert.Equal(t, 1, ThrottledConcurrency(&domain.EndpointHealthScore{HealthScore: healthScoreUnhealthy}, 4),
			"a reopened endpoint is throttled like any degraded endpoint")

		for range 40 {
			score, err = hs.RecordResult(context.Background(), DispatchResult{EndpointURL: url, Success: true, LatencyMs: 10, JobTimeoutMs: 1000})
			require.NoError(t, err)
		}
		assert.Greater(t, score.HealthScore, healthScoreDegraded, "sustained successes return the endpoint to healthy")
	})

	t.Run("strait-v2-plan#14 a failed probe keeps the endpoint closed", func(t *testing.T) {
		t.Parallel()
		store := newMockHealthScoreStore()
		hs := NewHealthScorer(store, WithHealthProbeCooldown(time.Hour))
		driveUnhealthy(t, hs)

		_, err := hs.RecordResult(context.Background(), DispatchResult{EndpointURL: url, Success: false, JobTimeoutMs: 1000})
		require.NoError(t, err)
		_, allowed, err := hs.CheckHealth(context.Background(), url)
		require.NoError(t, err)
		assert.False(t, allowed)
	})

	t.Run("strait-v2-plan#14 probing is off when no cooldown is set", func(t *testing.T) {
		t.Parallel()
		hs := NewHealthScorer(newMockHealthScoreStore())
		claimed, err := hs.ClaimProbe(context.Background(), url)
		require.NoError(t, err)
		assert.False(t, claimed)
	})
}
