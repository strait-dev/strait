package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/dispatch"
	"strait/internal/domain"
)

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestDISP138_RotatedSecretIsPickedUpWithinTheCacheTTL(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	current := []domain.JobSecret{{SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte("v1"))}}
	var loads atomic.Int32
	store := &mockExecutorStore{
		listSecretsFn: func(context.Context, string, string) ([]domain.JobSecret, error) {
			loads.Add(1)
			mu.Lock()
			defer mu.Unlock()
			return append([]domain.JobSecret(nil), current...), nil
		},
	}
	exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: store})
	job := &domain.Job{ID: "job-1", ProjectID: "proj-1", EnvironmentID: "env-1"}

	first, err := exec.dispatchSecrets(context.Background(), job)
	require.NoError(t, err)
	require.Equal(t, "v1", string(first[0].Value.Reveal()))

	mu.Lock()
	current = []domain.JobSecret{{SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte("v2"))}}
	mu.Unlock()

	t.Run("DISP-138 inside the ttl the cached value is served", func(t *testing.T) {
		cached, cacheErr := exec.dispatchSecrets(context.Background(), job)
		require.NoError(t, cacheErr)
		assert.Equal(t, "v1", string(cached[0].Value.Reveal()))
		assert.EqualValues(t, 1, loads.Load())
	})

	time.Sleep(dispatchMetadataCacheTTL + 150*time.Millisecond)

	t.Run("DISP-138 after the ttl a rotated secret is served", func(t *testing.T) {
		rotated, rotErr := exec.dispatchSecrets(context.Background(), job)
		require.NoError(t, rotErr)
		assert.Equal(t, "v2", string(rotated[0].Value.Reveal()))
	})

	t.Run("DISP-138 a new execution reads through the cache, never a stale per-execution copy", func(t *testing.T) {
		mu.Lock()
		current = []domain.JobSecret{{SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte("v3"))}}
		mu.Unlock()
		time.Sleep(dispatchMetadataCacheTTL + 150*time.Millisecond)

		// Two executions: each has its own per-execution dispatch cache.
		first := withDispatchCache(context.Background())
		second := withDispatchCache(context.Background())
		got1, err1 := exec.dispatchSecrets(first, job)
		require.NoError(t, err1)
		got2, err2 := exec.dispatchSecrets(second, job)
		require.NoError(t, err2)
		assert.Equal(t, "v3", string(got1[0].Value.Reveal()))
		assert.Equal(t, "v3", string(got2[0].Value.Reveal()))
	})

	t.Run("DISP-138 a deleted secret stops being sent after the ttl", func(t *testing.T) {
		mu.Lock()
		current = nil
		mu.Unlock()
		time.Sleep(dispatchMetadataCacheTTL + 150*time.Millisecond)
		gone, goneErr := exec.dispatchSecrets(context.Background(), job)
		require.NoError(t, goneErr)
		assert.Empty(t, gone)
	})

	t.Run("DISP-138 concurrent misses load once", func(t *testing.T) {
		before := loads.Load()
		time.Sleep(dispatchMetadataCacheTTL + 150*time.Millisecond)
		var wg sync.WaitGroup
		for range 16 {
			wg.Go(func() {
				_, _ = exec.dispatchSecrets(context.Background(), job)
			})
		}
		wg.Wait()
		assert.Equal(t, before+1, loads.Load())
	})
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestDISP139_SecretsLoadFailure(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) { hits.Add(1) }))
	t.Cleanup(srv.Close)

	var failures atomic.Int32
	store := &mockExecutorStore{}
	store.getJobFn = func(context.Context, string) (*domain.Job, error) { return testJob(srv.URL, 3, 5), nil }
	store.listSecretsFn = func(context.Context, string, string) ([]domain.JobSecret, error) {
		return nil, errors.New("secrets store down")
	}
	store.recordFailureFn = func(context.Context, string, time.Time, int, time.Duration) error {
		failures.Add(1)
		return nil
	}
	exec := newTargetExecutor(t, store, srv.Client())

	exec.execute(context.Background(), testRun(1))

	t.Run("DISP-139 no request is sent and no header set is half built", func(t *testing.T) {
		assert.Zero(t, hits.Load())
	})
	t.Run("DISP-139 the attempt is not charged to the endpoint", func(t *testing.T) {
		assert.Zero(t, failures.Load(), "the circuit must not count a call that was never made")
		assert.Empty(t, store.healthResults(), "the health score must not count a call that was never made")
	})
	t.Run("DISP-139 the run is snoozed for a later retry without spending an attempt", func(t *testing.T) {
		calls := store.statusUpdates()
		require.Len(t, calls, 1, "one move to waiting")
		assert.Equal(t, domain.RunStateRunning, calls[0].from)
		assert.Equal(t, domain.RunStateWaiting, calls[0].to)
		assert.NotNil(t, calls[0].fields["next_retry_at"])
		assert.NotContains(t, calls[0].fields, "attempt")
	})
	t.Run("DISP-139 the build error is a typed setup error that names the job, not the store", func(t *testing.T) {
		_, err := exec.dispatchSecrets(context.Background(), &domain.Job{ID: "job-9", ProjectID: "p", EnvironmentID: "e"})
		var setupErr *dispatch.SetupError
		require.ErrorAs(t, err, &setupErr)
		assert.False(t, setupErr.Permanent)
		assert.Contains(t, err.Error(), "job-9")
	})
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestDISP140_NoSecretCrossesAProject(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	store := &mockExecutorStore{
		listSecretsFn: func(_ context.Context, jobID, env string) ([]domain.JobSecret, error) {
			n := calls.Add(1)
			return []domain.JobSecret{{SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte(fmt.Sprintf("%s/%s/load-%d", jobID, env, n)))}}, nil
		},
	}
	exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: store})

	a := &domain.Job{ID: "job-1", ProjectID: "proj-a", EnvironmentID: "env-1"}
	b := &domain.Job{ID: "job-1", ProjectID: "proj-b", EnvironmentID: "env-1"}
	aStaging := &domain.Job{ID: "job-1", ProjectID: "proj-a", EnvironmentID: "env-2"}

	t.Run("DISP-140 project A and project B never share a cached secret, even for the same job id", func(t *testing.T) {
		gotA, err := exec.dispatchSecrets(context.Background(), a)
		require.NoError(t, err)
		gotB, err := exec.dispatchSecrets(context.Background(), b)
		require.NoError(t, err)
		assert.NotEqual(t, gotA[0].Value.Reveal(), gotB[0].Value.Reveal(), "B was served A's cached secret")
		assert.EqualValues(t, 2, calls.Load(), "each project loads its own")
	})

	t.Run("DISP-140 another environment of the same project is a separate entry", func(t *testing.T) {
		gotA, err := exec.dispatchSecrets(context.Background(), a)
		require.NoError(t, err)
		gotStaging, err := exec.dispatchSecrets(context.Background(), aStaging)
		require.NoError(t, err)
		assert.NotEqual(t, gotA[0].Value.Reveal(), gotStaging[0].Value.Reveal())
	})

	t.Run("DISP-140 the per-execution cache is scoped the same way", func(t *testing.T) {
		assert.NotEqual(t, dispatchSecretsCacheKey(a), dispatchSecretsCacheKey(b))
		assert.NotEqual(t, dispatchSecretsCacheKey(a), dispatchSecretsCacheKey(aStaging))
	})

	t.Run("DISP-140 the endpoint circuit and health keys are scoped by project", func(t *testing.T) {
		const url = "https://shared.example.com/hook"
		assert.NotEqual(t, dispatch.EndpointKey("proj-a", "", url), dispatch.EndpointKey("proj-b", "", url))
	})
}

func TestDISP154_TenantScopedDispatchState(t *testing.T) {
	t.Parallel()

	const url = "https://shared.example.com/hook"
	var mu sync.Mutex
	var circuitKeys []string
	store := &mockExecutorStore{}
	store.recordFailureFn = func(_ context.Context, key string, _ time.Time, _ int, _ time.Duration) error {
		mu.Lock()
		circuitKeys = append(circuitKeys, key)
		mu.Unlock()
		return nil
	}
	exec := newTargetExecutor(t, store, http.DefaultClient)

	jobA := testJob(url, 1, 5)
	jobA.ProjectID = "proj-a"
	jobB := testJob(url, 1, 5)
	jobB.ProjectID = "proj-b"

	exec.recordFailedDispatchSignals(context.Background(), jobA, failedDispatchSignalFailure)
	exec.recordFailedDispatchSignals(context.Background(), jobB, failedDispatchSignalFailure)

	t.Run("DISP-154 circuit rows are written under the call's own project", func(t *testing.T) {
		t.Parallel()
		mu.Lock()
		defer mu.Unlock()
		require.Len(t, circuitKeys, 2)
		assert.Equal(t, dispatch.EndpointKey("proj-a", "", url), circuitKeys[0])
		assert.Equal(t, dispatch.EndpointKey("proj-b", "", url), circuitKeys[1])
		assert.NotEqual(t, circuitKeys[0], circuitKeys[1])
	})

	t.Run("DISP-154 health rows are written under the call's own project", func(t *testing.T) {
		t.Parallel()
		keys := store.healthResults()
		require.Len(t, keys, 2)
		assert.Equal(t, dispatch.EndpointKey("proj-a", "", url), keys[0])
		assert.Equal(t, dispatch.EndpointKey("proj-b", "", url), keys[1])
	})

	t.Run("DISP-154 the guard cache never answers one project with another's decision", func(t *testing.T) {
		t.Parallel()
		cache := dispatch.NewGuardCache(time.Minute)
		now := time.Now()
		cache.SetAllowed(dispatch.EndpointKey("proj-a", "", url), now, dispatch.GuardState{CircuitAllowed: true, HealthAllowed: true})
		_, hitA := cache.Get(dispatch.EndpointKey("proj-a", "", url), now)
		_, hitB := cache.Get(dispatch.EndpointKey("proj-b", "", url), now)
		assert.True(t, hitA)
		assert.False(t, hitB)
	})
}

// secretBearingLogs runs one dispatch with secrets in every header and returns
// everything the executor logged.
//
//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestDISP141_SecretsStayOutOfEverySink(t *testing.T) {
	t.Parallel()

	const (
		secretValue  = "s3cr3t-value-7f3a91"
		signingValue = "signing-secret-b82c40"
	)
	var runToken string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		runToken = r.Header.Get("X-Run-Token")
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(srv.Close)

	store := &mockExecutorStore{}
	store.getJobFn = func(context.Context, string) (*domain.Job, error) {
		job := testJob(srv.URL+"/hook?api_key=query-secret-55", 2, 5)
		job.EndpointSigningSecret = signingValue
		return job, nil
	}
	store.listSecretsFn = func(context.Context, string, string) ([]domain.JobSecret, error) {
		return []domain.JobSecret{{SecretKey: "API_KEY", Value: domain.NewSecretValue([]byte(secretValue))}}, nil
	}
	exec := newTargetExecutor(t, store, srv.Client())
	var logs bytes.Buffer
	exec.logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	exec.execute(context.Background(), testRun(1))
	require.NotEmpty(t, runToken, "the call must have been made with a token")

	sinks := map[string]string{"logs": logs.String()}
	var stored strings.Builder
	for _, call := range store.statusUpdates() {
		fmt.Fprint(&stored, call.fields)
	}
	sinks["stored attempt fields"] = stored.String()

	for sink, text := range sinks {
		t.Run("DISP-141 "+sink+" hold no secret value, signing secret, run token, or query token", func(t *testing.T) {
			assert.NotContains(t, text, secretValue)
			assert.NotContains(t, text, signingValue)
			assert.NotContains(t, text, runToken)
			assert.NotContains(t, text, "query-secret-55")
		})
	}
	assert.NotEmpty(t, logs.String(), "the scan is only meaningful if the executor logged something")
}

func collectDispatchMetrics(t *testing.T, reader *sdkmetric.ManualReader) map[string][]metricdata.DataPoint[int64] {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	out := map[string][]metricdata.DataPoint[int64]{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if sum, ok := m.Data.(metricdata.Sum[int64]); ok {
				out[m.Name] = append(out[m.Name], sum.DataPoints...)
			}
		}
	}
	return out
}

//nolint:paralleltest // swaps the global meter provider
func TestDISP158_DispatchMetricsAndBoundedLabels(t *testing.T) {
	reader := setupSnoozeSkippedMetrics(t)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/boom" {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(srv.Close)

	e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
	run := &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1, Payload: []byte(`{"a":1}`)}
	_, err := e.dispatchToEndpoint(context.Background(), srv.URL+"/ok?token=zzz", run, nil)
	require.NoError(t, err)
	_, err = e.dispatchToEndpoint(context.Background(), srv.URL+"/boom?token=zzz", run, nil)
	require.Error(t, err)
	closed := httptest.NewServer(nil)
	closedURL := closed.URL
	closed.Close()
	_, err = e.dispatchToEndpoint(context.Background(), closedURL, run, nil)
	require.Error(t, err)

	points := collectDispatchMetrics(t, reader)

	t.Run("DISP-158 every attempt is counted by outcome and failure reason", func(t *testing.T) {
		got := map[string]int64{}
		for _, dp := range points["strait_dispatch_attempts_total"] {
			outcome, _ := dp.Attributes.Value("outcome")
			reason, _ := dp.Attributes.Value("failure_reason")
			got[outcome.AsString()+"/"+reason.AsString()] += dp.Value
		}
		assert.Equal(t, int64(1), got["success/none"])
		assert.Equal(t, int64(1), got["error/job_error"], "a 500 is a job error")
		assert.Equal(t, int64(1), got["error/unreachable"], "a refused connection is unreachable")
	})

	t.Run("DISP-158 every response is counted by status class", func(t *testing.T) {
		got := map[string]int64{}
		for _, dp := range points["strait_dispatch_response_status_total"] {
			class, _ := dp.Attributes.Value("status_class")
			got[class.AsString()] += dp.Value
		}
		assert.Equal(t, map[string]int64{"2xx": 1, "5xx": 1}, got)
	})

	t.Run("DISP-158 labels are bounded: only fixed keys, and no URL or message as a value", func(t *testing.T) {
		allowed := map[string]bool{"mode": true, "outcome": true, "failure_reason": true, "status_class": true}
		for name, dps := range points {
			if !strings.HasPrefix(name, "strait_dispatch_") {
				continue
			}
			for _, dp := range dps {
				for _, kv := range dp.Attributes.ToSlice() {
					assert.True(t, allowed[string(kv.Key)], "%s has unexpected label %s", name, kv.Key)
					assert.NotContains(t, kv.Value.String(), "://", "%s label %s holds a URL", name, kv.Key)
					assert.NotContains(t, kv.Value.String(), "/", "%s label %s holds a path", name, kv.Key)
					assert.NotContains(t, kv.Value.String(), "zzz", "%s label %s holds a token", name, kv.Key)
					assert.Less(t, len(kv.Value.String()), 24, "%s label %s is not a bounded value", name, kv.Key)
				}
			}
		}
	})

	t.Run("DISP-158 connect, first-byte, and transfer timings are recorded for a call", func(t *testing.T) {
		fresh := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}} // a new connection, so connect time exists
		exec := newTargetExecutor(t, nil, fresh)
		_, trace, callErr := exec.tracedDispatch(context.Background(), testJob(srv.URL+"/ok", 1, 5), testRun(1))
		require.NoError(t, callErr)
		require.NotNil(t, trace)
		assert.Positive(t, trace.ConnectMs)
		assert.Positive(t, trace.TtfbMs)
		assert.Positive(t, trace.TransferMs)
		assert.Positive(t, trace.DispatchMs)
	})
}
