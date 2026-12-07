package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Grace period enforcer: Run loop, WithAdvisoryLocker, deeper enforce paths

// Usage flusher: Run loop, advisory locker paths, upsert errors

// Downgrade applier: Run loop, SuspendExcessProjects path

// Budget monitor: checkRunLimitWarnings, WithRunLimitNotifications

// Concurrent reconciler: Run loop

// Cron: recordCronDrift, concurrent trigger races

func TestCronScheduler_RecordCronDrift_EmptyExpr(t *testing.T) {
	t.Parallel()

	cs := NewCronScheduler(context.Background(), &mockCronStore{}, &mockQueue{}, nil)
	// Empty cron expression should be a no-op.
	cs.recordCronDrift(context.Background(), "")
}

func TestCronScheduler_RecordCronDrift_InvalidExpr(t *testing.T) {
	t.Parallel()

	cs := NewCronScheduler(context.Background(), &mockCronStore{}, &mockQueue{}, nil)
	// Invalid expression should not panic.
	cs.recordCronDrift(context.Background(), "INVALID_EXPR")
}

func TestCronScheduler_RecordCronDrift_NilMetrics(t *testing.T) {
	t.Parallel()

	cs := NewCronScheduler(context.Background(), &mockCronStore{}, &mockQueue{}, nil)
	// Nil metrics should be a no-op.
	cs.recordCronDrift(context.Background(), "* * * * *")
}

func TestCronScheduler_ConcurrentTriggerSameJob(t *testing.T) {
	t.Parallel()

	var enqueued atomic.Int32
	ms := &mockCronStore{}
	q := &mockQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			enqueued.Add(1)
			return nil
		},
	}
	cs := NewCronScheduler(context.Background(), ms, q, nil)

	job := domain.Job{
		ID:                "job-race",
		ProjectID:         "p1",
		CronOverlapPolicy: domain.OverlapPolicyAllow,
		Cron:              "* * * * *",
	}

	var wg conc.WaitGroup
	for range 20 {
		wg.Go(func() {
			cs.triggerJob(context.Background(), job)
		})
	}
	wg.Wait()
	require.EqualValues(t, 1,
		enqueued.Load())
}

func TestCronScheduler_DurableFireKeySkipsWorkflowAfterLockRelease(t *testing.T) {
	t.Parallel()

	var triggered atomic.Int32
	ms := &mockCronStore{}
	wt := &mockWorkflowTrigger{
		triggerWorkflowFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride) (*domain.WorkflowRun, error) {
			triggered.Add(1)
			return &domain.WorkflowRun{ID: "wf-run-1"}, nil
		},
	}

	wf := domain.Workflow{ID: "wf-race", ProjectID: "p1", Cron: "* * * * *"}
	NewCronScheduler(context.Background(), ms, &mockQueue{}, wt).triggerWorkflow(context.Background(), wf)
	NewCronScheduler(context.Background(), ms, &mockQueue{}, wt).triggerWorkflow(context.Background(), wf)
	require.EqualValues(t, 1,
		triggered.Load(),
	)
}

func TestCronScheduler_TriggerJob_NoTTL_NilExpiresAt(t *testing.T) {
	t.Parallel()

	var capturedRun *domain.JobRun
	ms := &mockCronStore{}
	q := &mockQueue{
		enqueueFn: func(_ context.Context, r *domain.JobRun) error {
			capturedRun = r
			return nil
		},
	}
	cs := NewCronScheduler(context.Background(), ms, q, nil)

	job := domain.Job{
		ID:         "job-no-ttl",
		ProjectID:  "p1",
		RunTTLSecs: 0,
		Cron:       "* * * * *",
	}
	cs.triggerJob(context.Background(), job)
	require.NotNil(t, capturedRun)
	assert.Nil(t, capturedRun.ExpiresAt)
}

func TestCronScheduler_TriggerWorkflow_WithTimezone(t *testing.T) {
	t.Parallel()

	var triggered atomic.Int32
	wt := &mockWorkflowTrigger{
		triggerWorkflowFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride) (*domain.WorkflowRun, error) {
			triggered.Add(1)
			return &domain.WorkflowRun{}, nil
		},
	}
	ms := &mockCronStore{
		listCronWorkflowsFn: func(_ context.Context) ([]domain.Workflow, error) {
			return []domain.Workflow{
				{ID: "wf-tz", Cron: "0 9 * * *", CronTimezone: "America/New_York", ProjectID: "p1"},
			}, nil
		},
	}
	cs := NewCronScheduler(context.Background(), ms, &mockQueue{}, wt)
	err := cs.LoadJobs(context.Background())
	require.NoError(t,
		err)
}

func TestCronScheduler_TriggerWorkflow_SkipIfRunning_ActiveRuns(t *testing.T) {
	t.Parallel()

	var triggered atomic.Int32
	wt := &mockWorkflowTrigger{
		triggerWorkflowFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride) (*domain.WorkflowRun, error) {
			triggered.Add(1)
			return &domain.WorkflowRun{}, nil
		},
	}
	ms := &mockCronStore{
		countRunningWfRunsFn: func(_ context.Context, _ string) (int, error) {
			return 2, nil // 2 running
		},
	}
	cs := NewCronScheduler(context.Background(), ms, &mockQueue{}, wt)

	wf := domain.Workflow{
		ID:            "wf-skip-active",
		ProjectID:     "p1",
		Cron:          "* * * * *",
		SkipIfRunning: true,
	}
	cs.triggerWorkflow(context.Background(), wf)
	require.EqualValues(t, 0,
		triggered.Load(),
	)
}

func TestCronScheduler_LoadJobs_ListJobsError(t *testing.T) {
	t.Parallel()

	ms := &mockCronStore{
		listCronJobsFn: func(_ context.Context) ([]domain.Job, error) {
			return nil, errors.New("job list failed")
		},
	}
	cs := NewCronScheduler(context.Background(), ms, &mockQueue{}, nil)
	err := cs.LoadJobs(context.Background())
	require.Error(t, err)
}

// Batch flusher: GetJob error, enqueue error during flush, advisory lock races

func TestBatchFlusher_GetJobReturnsError(t *testing.T) {
	t.Parallel()

	bs := &covMockBatchStoreWithJobError{
		flushable: []store.FlushableBatch{
			{JobID: "job-missing", ProjectID: "proj-1", BatchKey: "", ItemCount: 1},
		},
	}
	var enqueued atomic.Int32
	q := &mockQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			enqueued.Add(1)
			return nil
		},
	}
	flusher := NewBatchFlusher(bs, q, time.Second)
	flusher.poll(context.Background())
	require.EqualValues(t, 0,
		enqueued.Load())
}

// covMockBatchStoreWithJobError is a batch store that returns an error from GetJob.
type covMockBatchStoreWithJobError struct {
	flushable []store.FlushableBatch
}

func (m *covMockBatchStoreWithJobError) ListFlushableBatches(_ context.Context) ([]store.FlushableBatch, error) {
	return m.flushable, nil
}

func (m *covMockBatchStoreWithJobError) DrainBatchBuffer(_ context.Context, _, _ string, _ int) ([]domain.BatchBufferItem, error) {
	return nil, nil
}

func (m *covMockBatchStoreWithJobError) ListBatchBufferItems(_ context.Context, _, _ string, _ int) ([]domain.BatchBufferItem, error) {
	return nil, nil
}

func (m *covMockBatchStoreWithJobError) DeleteBatchBufferItems(_ context.Context, _ []string) error {
	return nil
}

func (m *covMockBatchStoreWithJobError) GetJob(_ context.Context, _ string) (*domain.Job, error) {
	return nil, errors.New("job not found")
}

func (m *covMockBatchStoreWithJobError) CreateRun(_ context.Context, _ *domain.JobRun) error {
	return nil
}

func (m *covMockBatchStoreWithJobError) TryAdvisoryLock(_ context.Context, _ int64) (bool, error) {
	return true, nil
}

func (m *covMockBatchStoreWithJobError) ReleaseAdvisoryLock(_ context.Context, _ int64) error {
	return nil
}

func TestBatchFlusher_EnqueueError_Continues(t *testing.T) {
	t.Parallel()

	bs := &mockBatchStore{
		flushable: []store.FlushableBatch{
			{JobID: "job-1", ProjectID: "proj-1", BatchKey: "a", ItemCount: 1},
			{JobID: "job-1", ProjectID: "proj-1", BatchKey: "b", ItemCount: 1},
		},
		drainedItems: []domain.BatchBufferItem{
			{ID: "i1", Payload: json.RawMessage(`{}`), CreatedBy: "u1"},
		},
		jobs: map[string]*domain.Job{
			"job-1": {ID: "job-1", Enabled: true, TimeoutSecs: 60, BatchMaxSize: 10},
		},
	}
	var errorCount, successCount atomic.Int32
	q := &mockQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			if errorCount.Add(1) == 1 {
				return errors.New("queue full")
			}
			successCount.Add(1)
			return nil
		},
	}
	flusher := NewBatchFlusher(bs, q, time.Second)
	flusher.poll(context.Background())
	require.EqualValues(t, 1,
		successCount.Load())

	// First batch should fail, second should succeed.
}

func TestBatchFlusher_LargeBatch(t *testing.T) {
	t.Parallel()

	const batchSize = 100
	items := make([]domain.BatchBufferItem, batchSize)
	for i := range batchSize {
		items[i] = domain.BatchBufferItem{
			ID:        fmt.Sprintf("i-%d", i),
			Payload:   json.RawMessage(fmt.Sprintf(`{"idx":%d}`, i)),
			CreatedBy: "u1",
		}
	}

	bs := &mockBatchStore{
		flushable: []store.FlushableBatch{
			{JobID: "job-1", ProjectID: "proj-1", BatchKey: "", ItemCount: batchSize},
		},
		drainedItems: items,
		jobs: map[string]*domain.Job{
			"job-1": {ID: "job-1", Enabled: true, TimeoutSecs: 60, BatchMaxSize: batchSize},
		},
	}

	var capturedRun *domain.JobRun
	q := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			capturedRun = run
			return nil
		},
	}
	flusher := NewBatchFlusher(bs, q, time.Second)
	flusher.poll(context.Background())
	require.NotNil(t, capturedRun)

	var payload map[string]any
	require.NoError(t,
		json.Unmarshal(capturedRun.
			Payload,
			&payload,
		))

	payloadItems := payload["items"].([]any)
	require.Len(t, payloadItems,
		batchSize,
	)
}

// Debounce poller: TTL edge cases

func TestDebouncePoller_CustomTTL(t *testing.T) {
	t.Parallel()

	ttl := 120
	ds := &mockDebounceStore{
		duePending: []domain.DebouncePending{
			{
				ID:        "dp-1",
				JobID:     "job-1",
				ProjectID: "proj-1",
				Payload:   json.RawMessage(`{}`),
				TTLSecs:   &ttl,
				CreatedBy: "u1",
				FireAt:    time.Now().Add(-time.Second),
			},
		},
		jobs: map[string]*domain.Job{
			"job-1": {ID: "job-1", ProjectID: "proj-1", Enabled: true, TimeoutSecs: 300, RunTTLSecs: 600},
		},
	}
	var capturedRun *domain.JobRun
	q := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			capturedRun = run
			return nil
		},
	}
	poller := NewDebouncePoller(ds, q, time.Second)
	poller.poll(context.Background())
	require.False(t, capturedRun ==
		nil ||
		capturedRun.
			ExpiresAt ==
			nil)

	delta := time.Until(*capturedRun.ExpiresAt)
	require.False(t, delta <
		100*time.Second ||
		delta >
			140*
				time.
					Second)

	// TTLSecs=120, so ExpiresAt should be roughly 2 minutes from now.
}

func TestDebouncePoller_JobTTL_Fallback(t *testing.T) {
	t.Parallel()

	ds := &mockDebounceStore{
		duePending: []domain.DebouncePending{
			{
				ID:        "dp-1",
				JobID:     "job-1",
				ProjectID: "proj-1",
				Payload:   json.RawMessage(`{}`),
				TTLSecs:   nil,
				CreatedBy: "u1",
				FireAt:    time.Now().Add(-time.Second),
			},
		},
		jobs: map[string]*domain.Job{
			"job-1": {ID: "job-1", ProjectID: "proj-1", Enabled: true, TimeoutSecs: 300, RunTTLSecs: 600},
		},
	}
	var capturedRun *domain.JobRun
	q := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			capturedRun = run
			return nil
		},
	}
	poller := NewDebouncePoller(ds, q, time.Second)
	poller.poll(context.Background())
	require.False(t, capturedRun ==
		nil ||
		capturedRun.
			ExpiresAt ==
			nil)

	delta := time.Until(*capturedRun.ExpiresAt)
	require.False(t, delta <
		9*time.Minute ||
		delta >
			11*
				time.Minute,
	)

	// RunTTLSecs=600, so ExpiresAt should be roughly 10 minutes from now.
}

func TestDebouncePoller_TimeoutFallback(t *testing.T) {
	t.Parallel()

	ds := &mockDebounceStore{
		duePending: []domain.DebouncePending{
			{
				ID:        "dp-1",
				JobID:     "job-1",
				ProjectID: "proj-1",
				Payload:   json.RawMessage(`{}`),
				TTLSecs:   nil,
				CreatedBy: "u1",
				FireAt:    time.Now().Add(-time.Second),
			},
		},
		jobs: map[string]*domain.Job{
			"job-1": {ID: "job-1", ProjectID: "proj-1", Enabled: true, TimeoutSecs: 120, RunTTLSecs: 0},
		},
	}
	var capturedRun *domain.JobRun
	q := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			capturedRun = run
			return nil
		},
	}
	poller := NewDebouncePoller(ds, q, time.Second)
	poller.poll(context.Background())
	require.False(t, capturedRun ==
		nil ||
		capturedRun.
			ExpiresAt ==
			nil)

	delta := time.Until(*capturedRun.ExpiresAt)
	require.False(t, delta <
		2*time.Minute ||
		delta >
			4*time.
				Minute,
	)

	// TimeoutSecs=120 + 60 = 180s = 3 minutes.
}

func TestDebouncePoller_WithTags(t *testing.T) {
	t.Parallel()

	ds := &mockDebounceStore{
		duePending: []domain.DebouncePending{
			{
				ID:        "dp-1",
				JobID:     "job-1",
				ProjectID: "proj-1",
				Payload:   json.RawMessage(`{}`),
				Tags:      json.RawMessage(`{"env":"prod","region":"us"}`),
				CreatedBy: "u1",
				FireAt:    time.Now().Add(-time.Second),
			},
		},
		jobs: map[string]*domain.Job{
			"job-1": {ID: "job-1", ProjectID: "proj-1", Enabled: true, TimeoutSecs: 60},
		},
	}
	var capturedRun *domain.JobRun
	q := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			capturedRun = run
			return nil
		},
	}
	poller := NewDebouncePoller(ds, q, time.Second)
	poller.poll(context.Background())
	require.NotNil(t, capturedRun)
	require.False(t, capturedRun.
		Tags["env"] != "prod" ||
		capturedRun.
			Tags["region"] !=
			"us")
}

func TestDebouncePoller_Run_StopsOnCancel(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()

	ds := &mockDebounceStore{}
	q := &mockQueue{}
	poller := NewDebouncePoller(ds, q, 50*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	concWG.Go(func() {
		poller.Run(ctx)
		close(done)
	})

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		require.Fail(t, "Run did not stop on context cancel")
	}
}

// Stale subscription checker: locker error path

// SLO error budget: adversarial float inputs

func TestCalculateErrorBudget_ExtremeValues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		current float64
		target  float64
		metric  string
	}{
		{"very_small_success", 1e-15, 0.99, domain.SLOMetricSuccessRate},
		{"very_large_success", 1e15, 0.99, domain.SLOMetricSuccessRate},
		{"negative_target_latency", 1.0, -1.0, domain.SLOMetricP95LatencySecs},
		{"max_float_success", math.MaxFloat64, 0.99, domain.SLOMetricSuccessRate},
		{"max_float_latency", math.MaxFloat64, math.MaxFloat64, domain.SLOMetricP95LatencySecs},
		{"smallest_positive_latency", math.SmallestNonzeroFloat64, math.SmallestNonzeroFloat64, domain.SLOMetricP95LatencySecs},
		{"both_zero_latency", 0.0, 0.0, domain.SLOMetricP95LatencySecs},
		{"both_one_success", 1.0, 1.0, domain.SLOMetricSuccessRate},
		{"slightly_over_one", 1.001, 1.0, domain.SLOMetricSuccessRate},
		{"unknown_metric_with_values", 42.0, 99.0, "custom_metric_xyz"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			budget := CalculateErrorBudget(tt.current, tt.target, tt.metric)
			assert.False(t, math.
				IsInf(budget, 0))

			if budget < 0 || budget > 1 {
				assert.Equal(t, "custom_metric_xyz",

					tt.metric,
				)
			}
		})
	}
}

// Anomaly monitor: release lock error, detection error, notification paths

// Budget monitor: spending limit edge cases

// safeGo panic recovery

func TestSafeGo_RecoversPanic(t *testing.T) {
	// Not parallel: mutates package-level exitFunc.

	var exitCode int
	var exitCalled bool
	origExit := exitFunc
	exitFunc = func(code int) {
		exitCode = code
		exitCalled = true
	}
	defer func() { exitFunc = origExit }()

	var wg conc.WaitGroup
	safeGo(&wg, "test-panic", func() {
		panic("test panic in safeGo")
	})
	wg.Wait()
	require.True(t, exitCalled)
	require.Equal(t, 1,
		exitCode)
}

// Memory cleanup: Run loop

func TestMemoryCleanup_Run_StopsOnCancel(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()

	s := &advMockMemoryStore{}
	mc := NewMemoryCleanup(s, 50*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	concWG.Go(func() {
		mc.Run(ctx)
		close(done)
	})

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		require.Fail(t, "Run did not stop on context cancel")
	}
}

// Spending limit notification: CreateNotificationDelivery error

// Spending limit dedup across both 80% and 100%
