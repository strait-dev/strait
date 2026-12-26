//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package worker

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/dispatch"
	"strait/internal/domain"
	orcstore "strait/internal/store"
	"strait/internal/telemetry"
)

func TestSuccessfulDispatchSignals_WithEndpoint_DISP129(t *testing.T) {
	t.Parallel()

	job := &domain.Job{
		ID:          "job-1",
		ProjectID:   "project-1",
		EndpointURL: "https://example.com/run",
		TimeoutSecs: 30,
	}
	transition := successfulRunTransition{execDur: 1500 * time.Millisecond}

	signals := newSuccessfulDispatchSignals(job, transition, true)
	require.Equal(t,
		dispatch.EndpointKey(job.ProjectID, job.EnvironmentID, job.EndpointURL), signals.
			endpointKey)
	require.Equal(t,
		job.EndpointURL,
		signals.
			endpointURL,
	)
	require.True(t,
		signals.recordCircuitSuccess,
	)
	require.Equal(t,
		signals.endpointKey,

		signals.
			result.
			EndpointURL)
	require.True(t,
		signals.result.
			Success,
	)
	require.InDelta(t, 1500, signals.
		result.
		LatencyMs, 1e-9,
	)
	require.InDelta(t, 30000, signals.
		result.
		JobTimeoutMs, 1e-9,
	)
}

func TestSuccessfulDispatchSignals_SkipsCircuitSuccessWithoutEndpointOrFallback(t *testing.T) {
	t.Parallel()

	transition := successfulRunTransition{execDur: time.Second}

	withoutEndpoint := newSuccessfulDispatchSignals(&domain.Job{ProjectID: "project-1"}, transition, true)
	require.False(t,
		withoutEndpoint.
			recordCircuitSuccess,
	)

	withTx := newSuccessfulDispatchSignals(&domain.Job{
		ProjectID:   "project-1",
		EndpointURL: "https://example.com/run",
	}, transition, false)
	require.False(t,
		withTx.recordCircuitSuccess,
	)
}

func TestExecutorCircuitSuccessSampling_DISP130(t *testing.T) {
	t.Parallel()

	exec := &Executor{circuitSuccessSampleInterval: time.Hour}
	now := time.Unix(100, 0)

	require.True(t, exec.shouldRecordCircuitSuccess("endpoint-a", now))
	require.False(t, exec.shouldRecordCircuitSuccess("endpoint-a", now.Add(time.Second)))
	require.True(t, exec.shouldRecordCircuitSuccess("endpoint-b", now.Add(time.Second)))
	require.True(t, exec.shouldRecordCircuitSuccess("endpoint-a", now.Add(time.Hour)))
}

func TestExecutorCircuitSuccessSampling_BoundsTrackedEndpoints(t *testing.T) {
	t.Parallel()

	exec := &Executor{circuitSuccessSampleInterval: time.Hour}
	now := time.Unix(100, 0)
	for i := range endpointSampleStateLimit + 1000 {
		exec.shouldRecordCircuitSuccess("endpoint-"+strconv.Itoa(i), now)
	}
	exec.circuitSuccessMu.Lock()
	defer exec.circuitSuccessMu.Unlock()
	require.LessOrEqual(t, len(exec.lastCircuitSuccess), endpointSampleStateLimit)
}

func TestExecutorCircuitSuccessSampling_ClearResetsEndpoint(t *testing.T) {
	t.Parallel()

	exec := &Executor{circuitSuccessSampleInterval: time.Hour}
	now := time.Unix(100, 0)

	require.True(t, exec.shouldRecordCircuitSuccess("endpoint-a", now))
	require.False(t, exec.shouldRecordCircuitSuccess("endpoint-a", now.Add(time.Second)))
	exec.clearCircuitSuccessSample("endpoint-a")
	require.True(t, exec.shouldRecordCircuitSuccess("endpoint-a", now.Add(2*time.Second)))
}

func TestSuccessfulLatencyAnomaly_RecordsAboveDoubleP95(t *testing.T) {
	t.Parallel()

	transition := successfulRunTransition{
		started: true,
		execDur: 4500 * time.Millisecond,
	}
	stats := &orcstore.JobHealthStats{P95DurationSecs: 2}

	anomaly := newSuccessfulLatencyAnomaly(transition, stats)
	require.True(t,
		anomaly.record,
	)
	require.Equal(t,
		4500*time.
			Millisecond,
		anomaly.
			duration)
	require.Equal(t,
		2*time.Second,
		anomaly.
			p95)
}

func TestSuccessfulLatencyAnomaly_SkipsWithoutStartedStatsOrThreshold(t *testing.T) {
	t.Parallel()

	stats := &orcstore.JobHealthStats{P95DurationSecs: 2}
	tests := []struct {
		name       string
		transition successfulRunTransition
		stats      *orcstore.JobHealthStats
	}{
		{
			name:       "not started",
			transition: successfulRunTransition{started: false, execDur: 5 * time.Second},
			stats:      stats,
		},
		{
			name:       "no stats",
			transition: successfulRunTransition{started: true, execDur: 5 * time.Second},
			stats:      nil,
		},
		{
			name:       "zero p95",
			transition: successfulRunTransition{started: true, execDur: 5 * time.Second},
			stats:      &orcstore.JobHealthStats{},
		},
		{
			name:       "exactly double p95",
			transition: successfulRunTransition{started: true, execDur: 4 * time.Second},
			stats:      stats,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			anomaly := newSuccessfulLatencyAnomaly(tt.transition, tt.stats)
			require.False(t,
				anomaly.record,
			)
		})
	}
}

func TestRecordSuccessfulLatencyAnomaly_SwallowsStatsLookupError(t *testing.T) {
	t.Parallel()

	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey: testRunTokenKey,
		Store: &mockExecutorStore{
			getJobHealthStatsFn: func(context.Context, string, time.Time) (*orcstore.JobHealthStats, error) {
				return nil, errors.New("stats unavailable")
			},
		},
		AdaptiveTimeoutEnabled: true,
	})

	require.NotPanics(t, func() {
		exec.recordSuccessfulLatencyAnomaly(
			context.Background(),
			&domain.JobRun{ProjectID: testProjectID, ID: "run-stats-error", JobID: "job-stats-error"},
			&domain.Job{ID: "job-stats-error"},
			successfulRunTransition{started: true, execDur: 3 * time.Second},
			nil,
		)
	})
}

func TestRecordSuccessfulLatencyAnomaly_RecordsMetricsWhenConfigured(t *testing.T) {
	t.Parallel()

	t.Run("OBS-056 counts a latency anomaly without a job label", func(t *testing.T) {
		t.Parallel()
		reader := sdkmetric.NewManualReader()
		meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
		anomalies, err := meter.Int64Counter("strait_latency_anomalies_total")
		require.NoError(t, err)
		exec := NewExecutor(ExecutorConfig{
			JWTSigningKey: testRunTokenKey,
			Metrics:       &telemetry.Metrics{LatencyAnomalies: anomalies},
		})

		exec.recordSuccessfulLatencyAnomaly(
			context.Background(),
			&domain.JobRun{ProjectID: testProjectID, ID: "run-latency-anomaly", JobID: "job-latency-anomaly"},
			&domain.Job{ID: "job-latency-anomaly"},
			successfulRunTransition{started: true, execDur: 3 * time.Second},
			&orcstore.JobHealthStats{P95DurationSecs: 1},
		)

		var collected metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &collected))
		require.Len(t, collected.ScopeMetrics, 1)
		sum, ok := collected.ScopeMetrics[0].Metrics[0].Data.(metricdata.Sum[int64])
		require.True(t, ok)
		require.Len(t, sum.DataPoints, 1)
		assert.Equal(t, int64(1), sum.DataPoints[0].Value)
		assert.Equal(t, 0, sum.DataPoints[0].Attributes.Len())
	})
}

func TestFailedDispatchSignalPayload_Failure(t *testing.T) {
	t.Parallel()

	failedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	job := &domain.Job{
		ProjectID:   "project-1",
		EndpointURL: "https://example.com/run",
		TimeoutSecs: 30,
	}

	payload := newFailedDispatchSignalPayload(job, failedDispatchSignalFailure, failedAt)
	require.Equal(t,
		dispatch.EndpointKey(job.ProjectID, job.EnvironmentID, job.EndpointURL), payload.
			endpointKey)
	require.Equal(t,
		job.EndpointURL,
		payload.
			endpointURL,
	)
	require.Equal(t,
		"failure",
		payload.logName,
	)
	require.True(t,
		payload.circuitFailedAt.
			Equal(
				failedAt,
			))
	require.Equal(t,
		payload.endpointKey,

		payload.
			result.
			EndpointURL)
	require.False(t,
		payload.result.
			Success,
	)
	require.False(t,
		payload.result.
			TimedOut,
	)
	require.InDelta(t, 0, payload.
		result.LatencyMs, 1e-9,
	)
	require.InDelta(t, 30000, payload.
		result.
		JobTimeoutMs, 1e-9,
	)
}

func TestFailedDispatchSignalPayload_Timeout(t *testing.T) {
	t.Parallel()

	failedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	job := &domain.Job{
		ProjectID:   "project-1",
		EndpointURL: "https://example.com/run",
		TimeoutSecs: 45,
	}

	payload := newFailedDispatchSignalPayload(job, failedDispatchSignalTimeout, failedAt)
	require.Equal(t,
		"timeout",
		payload.logName,
	)
	require.True(t,
		payload.result.
			TimedOut,
	)
	require.InDelta(t, 45000, payload.
		result.
		LatencyMs, 1e-9,
	)
	require.InDelta(t, 45000, payload.
		result.
		JobTimeoutMs, 1e-9,
	)
}

func TestRecordFailedDispatchSignals_HandlesCircuitAndHealthErrors(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{
		recordFailureFn: func(context.Context, string, time.Time, int, time.Duration) error {
			return errors.New("record circuit failure")
		},
		recordHealthResultErr: errors.New("record health failure"),
	}
	exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: store})
	job := &domain.Job{
		ProjectID:   "project-signal-errors",
		EndpointURL: "https://example.com/signal-errors",
		TimeoutSecs: 30,
	}

	require.NotPanics(t, func() {
		exec.recordFailedDispatchSignals(context.Background(), job, failedDispatchSignalFailure)
	})
	require.Equal(t, []string{dispatch.EndpointKey(job.ProjectID, job.EnvironmentID, job.EndpointURL)}, store.healthResults())
}

func TestDeepSecEndpointStateKeyScopesByProject(t *testing.T) {
	t.Parallel()

	endpoint := "https://shared.example/run"
	a := dispatch.EndpointKey("proj-a", "", endpoint)
	b := dispatch.EndpointKey("proj-b", "", endpoint)
	require.NotEqual(t, b, a)
	require.False(t,
		strings.Contains(a, "\x00") ||

			strings.Contains(b, "\x00"))
	require.False(t,
		strings.Contains(a, endpoint) ||
			strings.Contains(b, endpoint))
	require.NotContains(t, dispatch.EndpointKey("", "", endpoint), endpoint, "INS-049 a key never holds the URL")
}

func TestHandleSuccess_LatencyAnomalyDetected(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{
		getJobHealthStatsFn: func(_ context.Context, _ string, _ time.Time) (*orcstore.JobHealthStats, error) {
			return &orcstore.JobHealthStats{P95DurationSecs: 1.0}, nil
		},
	}

	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey: testRunTokenKey,
		Pool:          NewPool(10),
		Queue:         &mockExecQueue{},
		Store:         store,
		PollInterval:  time.Hour,
	})

	startedAt := time.Now().Add(-3 * time.Second)
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", JobID: "job-1", StartedAt: &startedAt}
	job := &domain.Job{ID: "job-1", EndpointURL: "http://example.com"}

	require.NoError(t, exec.handleSuccess(context.Background(), run, job, nil))

	calls := store.statusUpdates()
	require.NotEmpty(t, calls)
	assert.Equal(t,
		domain.RunStateCompleted,

		calls[0].to)
}

func TestHandleSuccess_LatencyNormal(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{
		getJobHealthStatsFn: func(_ context.Context, _ string, _ time.Time) (*orcstore.JobHealthStats, error) {
			return &orcstore.JobHealthStats{P95DurationSecs: 10.0}, nil
		},
	}

	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey: testRunTokenKey,
		Pool:          NewPool(10),
		Queue:         &mockExecQueue{},
		Store:         store,
		PollInterval:  time.Hour,
	})

	startedAt := time.Now().Add(-500 * time.Millisecond)
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", JobID: "job-1", StartedAt: &startedAt}
	job := &domain.Job{ID: "job-1", EndpointURL: "http://example.com"}

	require.NoError(t, exec.handleSuccess(context.Background(), run, job, nil))

	calls := store.statusUpdates()
	require.NotEmpty(t, calls)
	assert.Equal(t,
		domain.RunStateCompleted,

		calls[0].to)
}

func TestHandleSuccess_NoStatsAvailable(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{
		getJobHealthStatsFn: func(_ context.Context, _ string, _ time.Time) (*orcstore.JobHealthStats, error) {
			return nil, nil
		},
	}

	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey: testRunTokenKey,
		Pool:          NewPool(10),
		Queue:         &mockExecQueue{},
		Store:         store,
		PollInterval:  time.Hour,
	})

	startedAt := time.Now().Add(-3 * time.Second)
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", JobID: "job-1", StartedAt: &startedAt}
	job := &domain.Job{ID: "job-1", EndpointURL: "http://example.com"}

	require.NoError(t, exec.handleSuccess(context.Background(), run, job, nil))

	calls := store.statusUpdates()
	require.NotEmpty(t, calls)
	assert.Equal(t,
		domain.RunStateCompleted,

		calls[0].to)
}
