package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Section separator.
// Reaper retention tests (event triggers)
// Section separator.

func TestReaper_ReapOldEventTriggers_DeletesFinished(t *testing.T) {
	t.Parallel()

	var deleteCalled atomic.Bool
	ms := &mockReaperStore{
		deleteEventTriggersFinishedBeforeFn: func(_ context.Context, _ time.Time, _ int) (int64, error) {
			deleteCalled.Store(true)
			return 10, nil
		},
	}

	r := NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, nil).
		WithEventTriggerRetention(30 * 24 * time.Hour)
	r.ReapOnce(context.Background())
	require.True(t, deleteCalled.
		Load())
}

func TestReaper_ReapOldEventTriggers_DeleteError_NoPanic(t *testing.T) {
	t.Parallel()

	ms := &mockReaperStore{
		deleteEventTriggersFinishedBeforeFn: func(_ context.Context, _ time.Time, _ int) (int64, error) {
			return 0, errors.New("delete failed")
		},
	}

	r := NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, nil).
		WithEventTriggerRetention(30 * 24 * time.Hour)
	r.ReapOnce(context.Background()) // should not panic
}

func TestReaper_ReapExpiredEventTriggers_MultipleExpired(t *testing.T) {
	t.Parallel()

	var updateCalls atomic.Int32
	ms := &mockReaperStore{
		listExpiredEventTriggersFn: func(_ context.Context) ([]domain.EventTrigger, error) {
			return []domain.EventTrigger{
				{ID: "et-1", SourceType: "job_run", JobRunID: "jr-1", Status: "waiting"},
				{ID: "et-2", SourceType: "job_run", JobRunID: "jr-2", Status: "waiting"},
			}, nil
		},
		getRunFn: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{ID: id, Status: domain.RunStateRunning}, nil
		},
		updateEventTriggerStatusFn: func(_ context.Context, _ string, status string, _ json.RawMessage, _ *time.Time, _ string) error {
			if status == "timed_out" {
				updateCalls.Add(1)
			}
			return nil
		},
		updateRunStatusFn: func(_ context.Context, _ string, _, _ domain.RunStateName, _ map[string]any) error {
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, nil)
	r.ReapOnce(context.Background())
	require.EqualValues(t, 2,
		updateCalls.Load())
}

func TestReaper_ReapExpiredEventTriggers_ListError(t *testing.T) {
	t.Parallel()

	ms := &mockReaperStore{
		listExpiredEventTriggersFn: func(_ context.Context) ([]domain.EventTrigger, error) {
			return nil, errors.New("list failed")
		},
	}

	r := NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, nil)
	r.ReapOnce(context.Background()) // should not panic
}

// Section separator.
// Cron scheduler extended tests.
// Section separator.

func TestCronScheduler_LoadJobs_WorkflowsAndJobs(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	s := &mockCronStore{
		listCronJobsFn: func(_ context.Context) ([]domain.Job, error) {
			return []domain.Job{
				{ID: "j-1", ProjectID: "proj-1", Cron: "*/5 * * * *"},
			}, nil
		},
		listCronWorkflowsFn: func(_ context.Context) ([]domain.Workflow, error) {
			return []domain.Workflow{
				{ID: "wf-1", ProjectID: "proj-1", Cron: "*/10 * * * *"},
			}, nil
		},
	}

	wt := &extMockWorkflowTrigger{}
	cs := NewCronScheduler(ctx, s, &mockQueue{}, wt)
	require.NoError(t,
		cs.LoadJobs(ctx))

	cs.Start()
	stopCtx := cs.Stop()
	<-stopCtx.Done()
}

func TestCronScheduler_TriggerJob_DefaultRunTTL(t *testing.T) {
	t.Parallel()

	var enqueuedRun *domain.JobRun
	q := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			enqueuedRun = run
			return nil
		},
	}

	ctx := context.Background()
	cs := NewCronScheduler(ctx, &mockCronStore{}, q, nil).
		WithDefaultRunTTLSecs(3600)

	job := domain.Job{
		ID:        "j-ttl",
		ProjectID: "proj-1",
		Cron:      "* * * * *",
	}
	cs.triggerJob(ctx, job)
	require.NotNil(t, enqueuedRun)
	require.NotNil(t, enqueuedRun.
		ExpiresAt,
	)

	expectedMin := time.Now().Add(3590 * time.Second)
	assert.False(t, enqueuedRun.
		ExpiresAt.
		Before(expectedMin))
}

func TestCronScheduler_TriggerJob_JobTTLOverridesDefault(t *testing.T) {
	t.Parallel()

	var enqueuedRun *domain.JobRun
	q := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			enqueuedRun = run
			return nil
		},
	}

	ctx := context.Background()
	cs := NewCronScheduler(ctx, &mockCronStore{}, q, nil).
		WithDefaultRunTTLSecs(3600)

	job := domain.Job{
		ID:         "j-ttl-override",
		ProjectID:  "proj-1",
		Cron:       "* * * * *",
		RunTTLSecs: 60, // 1 minute
	}
	cs.triggerJob(ctx, job)
	require.NotNil(t, enqueuedRun)
	require.NotNil(t, enqueuedRun.
		ExpiresAt,
	)

	// Job-level TTL (60s) should take precedence over default (3600s).
	maxExpiry := time.Now().Add(70 * time.Second)
	assert.False(t, enqueuedRun.
		ExpiresAt.
		After(maxExpiry),
	)
}

func TestCronScheduler_TriggerWorkflow_AlreadyRunning_Skips(t *testing.T) {
	t.Parallel()

	var triggerCalled atomic.Bool
	s := &mockCronStore{
		countRunningWfRunsFn: func(_ context.Context, _ string) (int, error) {
			return 1, nil // already running
		},
	}

	wt := &extMockWorkflowTrigger{
		triggerFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride, _ map[string]string) (*domain.WorkflowRun, error) {
			triggerCalled.Store(true)
			return &domain.WorkflowRun{}, nil
		},
	}

	ctx := context.Background()
	cs := NewCronScheduler(ctx, s, &mockQueue{}, wt)

	wf := domain.Workflow{
		ID:            "wf-skip",
		ProjectID:     "proj-1",
		Cron:          "* * * * *",
		SkipIfRunning: true,
	}
	cs.triggerWorkflow(ctx, wf)
	require.False(t, triggerCalled.
		Load())
}

func TestCronScheduler_TriggerWorkflow_CountError_Aborts(t *testing.T) {
	t.Parallel()

	var triggerCalled atomic.Bool
	s := &mockCronStore{
		countRunningWfRunsFn: func(_ context.Context, _ string) (int, error) {
			return 0, errors.New("count error")
		},
	}

	wt := &extMockWorkflowTrigger{
		triggerFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride, _ map[string]string) (*domain.WorkflowRun, error) {
			triggerCalled.Store(true)
			return &domain.WorkflowRun{}, nil
		},
	}

	ctx := context.Background()
	cs := NewCronScheduler(ctx, s, &mockQueue{}, wt)

	wf := domain.Workflow{
		ID:            "wf-count-err",
		ProjectID:     "proj-1",
		Cron:          "* * * * *",
		SkipIfRunning: true,
	}
	cs.triggerWorkflow(ctx, wf)
	require.False(t, triggerCalled.
		Load())
}

func TestCronScheduler_TriggerWorkflow_TriggerError_NoPanic(t *testing.T) {
	t.Parallel()

	s := &mockCronStore{
		countRunningWfRunsFn: func(_ context.Context, _ string) (int, error) {
			return 0, nil
		},
	}

	wt := &extMockWorkflowTrigger{
		triggerFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride, _ map[string]string) (*domain.WorkflowRun, error) {
			return nil, errors.New("trigger failed")
		},
	}

	ctx := context.Background()
	cs := NewCronScheduler(ctx, s, &mockQueue{}, wt)

	wf := domain.Workflow{
		ID:            "wf-fail",
		ProjectID:     "proj-1",
		Cron:          "* * * * *",
		SkipIfRunning: true,
	}
	cs.triggerWorkflow(ctx, wf) // should not panic
}

func TestCronScheduler_TriggerJob_EnqueueError_NoPanic(t *testing.T) {
	t.Parallel()

	q := &mockQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			return errors.New("enqueue failed")
		},
	}

	ctx := context.Background()
	cs := NewCronScheduler(ctx, &mockCronStore{}, q, nil)

	job := domain.Job{
		ID:        "j-enqueue-err",
		ProjectID: "proj-1",
		Cron:      "* * * * *",
	}
	cs.triggerJob(ctx, job) // should not panic
}

func TestCronScheduler_TriggerWorkflow_WithTimezone_Ext(t *testing.T) {
	t.Parallel()

	var triggerCalled atomic.Bool
	s := &mockCronStore{
		listCronJobsFn: func(_ context.Context) ([]domain.Job, error) {
			return nil, nil
		},
		listCronWorkflowsFn: func(_ context.Context) ([]domain.Workflow, error) {
			return []domain.Workflow{
				{ID: "wf-tz", ProjectID: "proj-1", Cron: "0 9 * * *", CronTimezone: "America/New_York"},
			}, nil
		},
	}

	wt := &extMockWorkflowTrigger{
		triggerFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride, _ map[string]string) (*domain.WorkflowRun, error) {
			triggerCalled.Store(true)
			return &domain.WorkflowRun{}, nil
		},
	}

	ctx := context.Background()
	cs := NewCronScheduler(ctx, s, &mockQueue{}, wt)
	require.NoError(t,
		cs.LoadJobs(ctx))

	// Just verify it loads without error; timezone processing is handled by the cron library.
	cs.Start()
	stopCtx := cs.Stop()
	<-stopCtx.Done()
}

// Section separator.
// Usage Flusher extended tests.
// Section separator.

// Section separator.
// Usage Report Emailer extended tests.
// Section separator.

// Section separator.
// Helper mock types.
// Section separator.

type extMockWorkflowTrigger struct {
	triggerFn func(ctx context.Context, workflowID, projectID string, payload json.RawMessage, triggeredBy string, stepOverrides []domain.StepOverride, extraTags map[string]string) (*domain.WorkflowRun, error)
}

func (m *extMockWorkflowTrigger) TriggerWorkflow(ctx context.Context, workflowID, projectID string, payload json.RawMessage, triggeredBy string, stepOverrides []domain.StepOverride, extraTags map[string]string) (*domain.WorkflowRun, error) {
	if m.triggerFn != nil {
		return m.triggerFn(ctx, workflowID, projectID, payload, triggeredBy, stepOverrides, extraTags)
	}
	return &domain.WorkflowRun{}, nil
}
