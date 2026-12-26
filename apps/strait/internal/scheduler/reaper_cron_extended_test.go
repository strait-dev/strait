package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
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

// EVT-069: the export reads an event wait from its row, so ended waits stay while the export is behind.
func TestReaperKeepsEventWaitsForTheExport_EVT069(t *testing.T) {
	t.Parallel()
	const window = 30 * 24 * time.Hour

	for name, tc := range map[string]struct {
		lagging bool
		err     error
		deletes bool
	}{
		"the export is up to date":    {deletes: true},
		"the export is behind":        {lagging: true},
		"the export cannot be judged": {err: errors.New("no answer")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var asked, before time.Time
			ms := &mockReaperStore{
				analyticsExportLaggingFn: func(_ context.Context, _ store.SystemScope, at time.Time) (bool, error) {
					asked = at
					return tc.lagging, tc.err
				},
				deleteEventTriggersFinishedBeforeFn: func(_ context.Context, at time.Time, _ int) (int64, error) {
					before = at
					return 1, nil
				},
			}

			NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, nil).WithEventTriggerRetention(window).
				ReapOnce(context.Background())

			require.False(t, asked.IsZero(), "the pass asks for the lag of the export")
			assert.Equal(t, tc.deletes, !before.IsZero())
			if tc.deletes {
				assert.Equal(t, window-retentionExportLag, asked.Sub(before), "both ages count from one clock reading")
			}
		})
	}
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

// Section separator.
// Cron scheduler extended tests.
// Section separator.

func TestTRIG014_JobAndPipelineSchedulesFireTogether(t *testing.T) {
	t.Parallel()

	st := &mockCronStore{
		listCronJobsFn: func(_ context.Context) ([]domain.Job, error) {
			return []domain.Job{{ID: "j-1", ProjectID: "proj-1", Cron: "*/5 * * * *"}}, nil
		},
		listCronPipelinesFn: func(_ context.Context) ([]domain.Pipeline, error) {
			return []domain.Pipeline{{ID: "wf-1", ProjectID: "proj-1", Cron: "*/10 * * * *"}}, nil
		},
	}
	var triggered atomic.Int32
	sink := &trigRunSink{}
	cs := NewCronScheduler(st, sink.queue(), &extMockPipelineTrigger{
		triggerFn: func(context.Context, string, string, json.RawMessage, string, []domain.StepOverride, map[string]string) (*domain.PipelineRun, error) {
			triggered.Add(1)
			return &domain.PipelineRun{}, nil
		},
	})
	setClock(cs, time.Date(2026, time.June, 1, 9, 10, 0, 0, time.UTC))

	fireDue(t, cs)

	require.Equal(t, 1, sink.count())
	require.EqualValues(t, 1, triggered.Load())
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
	cs := NewCronScheduler(&mockCronStore{}, q, nil).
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
	cs := NewCronScheduler(&mockCronStore{}, q, nil).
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

func TestCronScheduler_TriggerPipeline_AlreadyRunning_Skips(t *testing.T) {
	t.Parallel()

	var triggerCalled atomic.Bool
	s := &mockCronStore{
		countRunningWfRunsFn: func(_ context.Context, _ string) (int, error) {
			return 1, nil // already running
		},
	}

	wt := &extMockPipelineTrigger{
		triggerFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride, _ map[string]string) (*domain.PipelineRun, error) {
			triggerCalled.Store(true)
			return &domain.PipelineRun{}, nil
		},
	}

	ctx := context.Background()
	cs := NewCronScheduler(s, &mockQueue{}, wt)

	wf := domain.Pipeline{
		ID:                "wf-skip",
		ProjectID:         "proj-1",
		Cron:              "* * * * *",
		CronOverlapPolicy: domain.OverlapPolicySkip,
	}
	cs.triggerPipeline(ctx, wf)
	require.False(t, triggerCalled.
		Load())
}

func TestCronScheduler_TriggerPipeline_CountError_Aborts(t *testing.T) {
	t.Parallel()

	var triggerCalled atomic.Bool
	s := &mockCronStore{
		countRunningWfRunsFn: func(_ context.Context, _ string) (int, error) {
			return 0, errors.New("count error")
		},
	}

	wt := &extMockPipelineTrigger{
		triggerFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride, _ map[string]string) (*domain.PipelineRun, error) {
			triggerCalled.Store(true)
			return &domain.PipelineRun{}, nil
		},
	}

	ctx := context.Background()
	cs := NewCronScheduler(s, &mockQueue{}, wt)

	wf := domain.Pipeline{
		ID:                "wf-count-err",
		ProjectID:         "proj-1",
		Cron:              "* * * * *",
		CronOverlapPolicy: domain.OverlapPolicySkip,
	}
	cs.triggerPipeline(ctx, wf)
	require.False(t, triggerCalled.
		Load())
}

func TestCronScheduler_TriggerPipeline_TriggerError_NoPanic(t *testing.T) {
	t.Parallel()

	s := &mockCronStore{
		countRunningWfRunsFn: func(_ context.Context, _ string) (int, error) {
			return 0, nil
		},
	}

	wt := &extMockPipelineTrigger{
		triggerFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride, _ map[string]string) (*domain.PipelineRun, error) {
			return nil, errors.New("trigger failed")
		},
	}

	ctx := context.Background()
	cs := NewCronScheduler(s, &mockQueue{}, wt)

	wf := domain.Pipeline{
		ID:                "wf-fail",
		ProjectID:         "proj-1",
		Cron:              "* * * * *",
		CronOverlapPolicy: domain.OverlapPolicySkip,
	}
	cs.triggerPipeline(ctx, wf) // should not panic
}

func TestCronScheduler_TriggerJob_EnqueueError_NoPanic(t *testing.T) {
	t.Parallel()

	q := &mockQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			return errors.New("enqueue failed")
		},
	}

	ctx := context.Background()
	cs := NewCronScheduler(&mockCronStore{}, q, nil)

	job := domain.Job{
		ID:        "j-enqueue-err",
		ProjectID: "proj-1",
		Cron:      "* * * * *",
	}
	cs.triggerJob(ctx, job) // should not panic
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

type extMockPipelineTrigger struct {
	triggerFn func(ctx context.Context, pipelineID, projectID string, payload json.RawMessage, triggeredBy string, stepOverrides []domain.StepOverride, extraTags map[string]string) (*domain.PipelineRun, error)
}

func (m *extMockPipelineTrigger) TriggerLoadedPipeline(ctx context.Context, wf *domain.Pipeline, projectID string, payload json.RawMessage, triggeredBy string, stepOverrides []domain.StepOverride, extraTags map[string]string) (*domain.PipelineRun, error) {
	if m.triggerFn != nil {
		return m.triggerFn(ctx, wf.ID, projectID, payload, triggeredBy, stepOverrides, extraTags)
	}
	return &domain.PipelineRun{}, nil
}
