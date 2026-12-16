package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestReaper_ReapStale_RetriesWhenAttemptsRemain(t *testing.T) {
	t.Parallel()
	var transitioned atomic.Int32
	ms := &mockReaperStore{
		listStaleRunsFn: func(_ context.Context, _ time.Duration) ([]domain.JobRun, error) {
			return []domain.JobRun{
				{ID: "run-1", JobID: "job-1", Status: domain.RunStateRunning, Attempt: 1},
				{ID: "run-2", JobID: "job-2", Status: domain.RunStateRunning, Attempt: 1},
			}, nil
		},
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return &domain.Job{MaxAttempts: 3}, nil
		},
		listExpiredRunsFn: func(_ context.Context) ([]domain.JobRun, error) {
			return nil, nil
		},
		updateRunStatusFn: func(_ context.Context, _ string, from, to domain.RunStateName, fields map[string]any) error {
			assert.Equal(t, domain.
				RunStateRunning,
				from)
			assert.Equal(t, domain.
				RunStateQueued,
				to)
			assert.EqualValues(t, 2,
				fields["attempt"],
			)
			retryAt, ok := fields["next_retry_at"].(time.Time)
			assert.True(t, ok, "the requeue write carries the retry time")
			assert.False(t, retryAt.Before(time.Now()))

			transitioned.Add(1)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapStale(context.Background())
	require.EqualValues(t, 2,
		transitioned.Load())
}

func TestReaper_ReapStale_CrashesWhenAttemptsExhausted(t *testing.T) {
	t.Parallel()
	runs := make([]domain.JobRun, 1000)
	for i := range runs {
		runs[i] = domain.JobRun{
			ID:      fmt.Sprintf("run-%03d", i),
			JobID:   "job-1",
			Status:  domain.RunStateRunning,
			Attempt: 3,
		}
	}

	var transitioned atomic.Int32
	ms := &mockReaperStore{
		listStaleRunsFn: func(_ context.Context, _ time.Duration) ([]domain.JobRun, error) {
			return runs, nil
		},
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return &domain.Job{MaxAttempts: 3}, nil
		},
		listExpiredRunsFn: func(_ context.Context) ([]domain.JobRun, error) {
			return nil, nil
		},
		updateRunStatusFn: func(_ context.Context, _ string, from, to domain.RunStateName, _ map[string]any) error {
			require.Equal(t, domain.
				RunStateRunning,
				from)
			require.Equal(t, domain.
				RunStateDeadLetter,
				to)

			transitioned.Add(1)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapStale(context.Background())
	require.Equal(t, int32(len(runs)), transitioned.
		Load())
}

func TestReaper_ReapExpired(t *testing.T) {
	t.Parallel()
	var transitioned atomic.Int32
	ms := &mockReaperStore{
		listStaleRunsFn: func(_ context.Context, _ time.Duration) ([]domain.JobRun, error) {
			return nil, nil
		},
		listExpiredRunsFn: func(_ context.Context) ([]domain.JobRun, error) {
			return []domain.JobRun{
				{ID: "run-1", JobID: "job-1", Status: domain.RunStateQueued},
			}, nil
		},
		updateRunStatusFn: func(_ context.Context, _ string, _ domain.RunStateName, to domain.RunStateName, _ map[string]any) error {
			assert.Equal(t, domain.
				RunStateExpired,
				to)

			transitioned.Add(1)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapExpired(context.Background())
	require.EqualValues(t, 1,
		transitioned.Load())
}

func TestReaper_NoStaleRuns(t *testing.T) {
	t.Parallel()
	var transitioned atomic.Int32
	ms := &mockReaperStore{
		listStaleRunsFn: func(_ context.Context, _ time.Duration) ([]domain.JobRun, error) {
			return nil, nil
		},
		listExpiredRunsFn: func(_ context.Context) ([]domain.JobRun, error) {
			return nil, nil
		},
		updateRunStatusFn: func(_ context.Context, _ string, _ domain.RunStateName, _ domain.RunStateName, _ map[string]any) error {
			transitioned.Add(1)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapStale(context.Background())
	r.reapExpired(context.Background())
	require.EqualValues(t, 0,
		transitioned.Load())
}

func TestReaper_RunLoop(t *testing.T) {
	t.Parallel()
	var ticked atomic.Int32
	ms := &mockReaperStore{
		listStaleRunsFn: func(_ context.Context, _ time.Duration) ([]domain.JobRun, error) {
			ticked.Add(1)
			return nil, nil
		},
		listExpiredRunsFn: func(_ context.Context) ([]domain.JobRun, error) {
			return nil, nil
		},
	}

	r := NewReaper(ms, 50*time.Millisecond, 30*time.Second, 0, 0, false, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	r.Job().Run(ctx)
	require.GreaterOrEqual(t, ticked.Load(), int32(1))
}

func TestReaper_ReapStale_ListError(t *testing.T) {
	t.Parallel()
	var transitioned atomic.Int32
	ms := &mockReaperStore{
		listStaleRunsFn: func(_ context.Context, _ time.Duration) ([]domain.JobRun, error) {
			return nil, errors.New("list stale failed")
		},
		updateRunStatusFn: func(_ context.Context, _ string, _, _ domain.RunStateName, _ map[string]any) error {
			transitioned.Add(1)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapStale(context.Background())
	require.EqualValues(t, 0,
		transitioned.Load())
}

func TestReaper_ReapStale_UpdateError(t *testing.T) {
	t.Parallel()
	var transitioned atomic.Int32
	var updateCalls atomic.Int32
	ms := &mockReaperStore{
		listStaleRunsFn: func(_ context.Context, _ time.Duration) ([]domain.JobRun, error) {
			return []domain.JobRun{
				{ID: "run-1", JobID: "job-1", Status: domain.RunStateRunning},
				{ID: "run-2", JobID: "job-2", Status: domain.RunStateRunning},
			}, nil
		},
		updateRunStatusFn: func(_ context.Context, id string, _, _ domain.RunStateName, _ map[string]any) error {
			updateCalls.Add(1)
			if id == "run-1" {
				return errors.New("update failed")
			}
			transitioned.Add(1)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapStale(context.Background())
	require.EqualValues(t, 2,
		updateCalls.Load())
	require.EqualValues(t, 1,
		transitioned.Load())
}

func TestReaper_ReapExpired_ListError(t *testing.T) {
	t.Parallel()
	var transitioned atomic.Int32
	ms := &mockReaperStore{
		listExpiredRunsFn: func(_ context.Context) ([]domain.JobRun, error) {
			return nil, errors.New("list expired failed")
		},
		updateRunStatusFn: func(_ context.Context, _ string, _, _ domain.RunStateName, _ map[string]any) error {
			transitioned.Add(1)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapExpired(context.Background())
	require.EqualValues(t, 0,
		transitioned.Load())
}

func TestReaper_ReapExpired_UpdateError(t *testing.T) {
	t.Parallel()
	var transitioned atomic.Int32
	var updateCalls atomic.Int32
	ms := &mockReaperStore{
		listExpiredRunsFn: func(_ context.Context) ([]domain.JobRun, error) {
			return []domain.JobRun{
				{ID: "run-1", JobID: "job-1", Status: domain.RunStateQueued},
				{ID: "run-2", JobID: "job-2", Status: domain.RunStateRunning},
			}, nil
		},
		updateRunStatusFn: func(_ context.Context, id string, _, _ domain.RunStateName, _ map[string]any) error {
			updateCalls.Add(1)
			if id == "run-1" {
				return errors.New("update failed")
			}
			transitioned.Add(1)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapExpired(context.Background())
	require.EqualValues(t, 2,
		updateCalls.Load())
	require.EqualValues(t, 1,
		transitioned.Load())
}

func TestReapInconsistentEventTriggers_PipelineStepReconciled(t *testing.T) {
	t.Parallel()

	var onEventCalled bool
	ms := &mockReaperStore{
		listReceivedEventTriggersWithStaleStepsFn: func(_ context.Context) ([]domain.EventTrigger, error) {
			return []domain.EventTrigger{
				{
					ID:                "evt-stale",
					SourceType:        domain.EventSourcePipelineStep,
					TriggerType:       domain.TriggerTypeEvent,
					PipelineRunID:     "wfr-1",
					PipelineStepRunID: "wsr-1",
					Status:            domain.EventTriggerStatusReceived,
				},
			}, nil
		},
	}

	wfCb := &mockPipelineCallback{
		onEventReceivedFn: func(_ context.Context, _ *domain.EventTrigger) error {
			onEventCalled = true
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.pipelineCallback = wfCb
	r.ReapOnce(context.Background())
	require.True(t, onEventCalled)
}

func TestReapInconsistentEventTriggers_SleepReconciled(t *testing.T) {
	t.Parallel()

	var onStepCompletedCalled bool
	ms := &mockReaperStore{
		listReceivedEventTriggersWithStaleStepsFn: func(_ context.Context) ([]domain.EventTrigger, error) {
			return []domain.EventTrigger{
				{
					ID:                "evt-sleep-stale",
					SourceType:        domain.EventSourcePipelineStep,
					TriggerType:       domain.TriggerTypeSleep,
					PipelineRunID:     "wfr-1",
					PipelineStepRunID: "wsr-1",
					Status:            domain.EventTriggerStatusReceived,
				},
			}, nil
		},
	}

	wfCb := &mockPipelineCallback{
		onStepCompletedFn: func(_ context.Context, _ string, _ string) {
			onStepCompletedCalled = true
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.pipelineCallback = wfCb
	r.ReapOnce(context.Background())
	require.True(t, onStepCompletedCalled)
}

func TestReapInconsistentEventTriggers_JobRunReconciled(t *testing.T) {
	t.Parallel()

	var resumedTrigger, resumedRun string
	ms := &mockReaperStore{
		listReceivedEventTriggersWithStaleStepsFn: func(_ context.Context) ([]domain.EventTrigger, error) {
			return []domain.EventTrigger{
				{
					ID:              "evt-jr-stale",
					SourceType:      domain.EventSourceJobRun,
					JobRunID:        "run-stale",
					Status:          domain.EventTriggerStatusReceived,
					ResponsePayload: json.RawMessage(`{"approved":true}`),
				},
			}, nil
		},
		resumeFromReceivedWaitFn: func(_ context.Context, triggerID, runID string) (bool, error) {
			resumedTrigger, resumedRun = triggerID, runID
			return true, nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.ReapOnce(context.Background())
	require.Equal(t, "evt-jr-stale", resumedTrigger)
	require.Equal(t, "run-stale", resumedRun)
}

func TestReapInconsistentEventTriggers_ListError(t *testing.T) {
	t.Parallel()

	ms := &mockReaperStore{
		listReceivedEventTriggersWithStaleStepsFn: func(_ context.Context) ([]domain.EventTrigger, error) {
			return nil, errors.New("db error")
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.ReapOnce(context.Background()) // should not panic
}

func TestReapOldEventTriggers_RetentionDisabled(t *testing.T) {
	t.Parallel()

	ms := &mockReaperStore{}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	// eventTriggerRetention defaults to 0 → skip
	r.ReapOnce(context.Background()) // should not panic or call delete
}

func TestReapOldEventTriggers_DeleteError(t *testing.T) {
	t.Parallel()

	ms := &mockReaperStore{
		deleteEventTriggersFinishedBeforeFn: func(_ context.Context, _ time.Time, _ int) (int64, error) {
			return 0, errors.New("delete failed")
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.eventTriggerRetention = 24 * time.Hour
	r.ReapOnce(context.Background()) // should not panic
}

// reapInconsistentEventTriggers: OnEventReceived error continues to next trigger.
func TestReapInconsistentEventTriggers_EventReceivedError(t *testing.T) {
	t.Parallel()

	var requeuedRunID string
	ms := &mockReaperStore{
		listReceivedEventTriggersWithStaleStepsFn: func(_ context.Context) ([]domain.EventTrigger, error) {
			return []domain.EventTrigger{
				{
					ID:                "evt-err",
					SourceType:        domain.EventSourcePipelineStep,
					TriggerType:       domain.TriggerTypeEvent,
					PipelineRunID:     "wfr-1",
					PipelineStepRunID: "wsr-1",
				},
				{
					ID:         "evt-jr",
					SourceType: domain.EventSourceJobRun,
					JobRunID:   "run-2",
				},
			}, nil
		},
		resumeFromReceivedWaitFn: func(_ context.Context, _, runID string) (bool, error) {
			requeuedRunID = runID
			return true, nil
		},
	}

	wfCb := &mockPipelineCallback{
		onEventReceivedFn: func(_ context.Context, _ *domain.EventTrigger) error {
			return errors.New("callback failed")
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.pipelineCallback = wfCb
	r.ReapOnce(context.Background())
	require.Equal(t, "run-2",
		requeuedRunID,
	)

	// The second trigger (job run) should still be processed despite the first failing.
}

// reapInconsistentEventTriggers: empty job run ID is skipped.
func TestReapInconsistentEventTriggers_EmptyJobRunID(t *testing.T) {
	t.Parallel()

	var updateCalled bool
	ms := &mockReaperStore{
		listReceivedEventTriggersWithStaleStepsFn: func(_ context.Context) ([]domain.EventTrigger, error) {
			return []domain.EventTrigger{
				{
					ID:         "evt-nojr",
					SourceType: domain.EventSourceJobRun,
					JobRunID:   "", // empty, should be skipped
				},
			}, nil
		},
		updateRunStatusFn: func(_ context.Context, _ string, _ domain.RunStateName, _ domain.RunStateName, _ map[string]any) error {
			updateCalled = true
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.ReapOnce(context.Background())
	require.False(t, updateCalled)
}

func TestReaper_ReapStalledPipelines_Reconcile(t *testing.T) {
	t.Parallel()

	var reconciled atomic.Int32
	ms := &mockReaperStore{
		listStalledPipelineRunsFn: func(_ context.Context, _ time.Duration) ([]domain.PipelineRun, error) {
			return []domain.PipelineRun{{ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}}, nil
		},
	}
	cb := &mockPipelineCallback{
		reconcileFn: func(_ context.Context, pipelineRunID string) error {
			require.Equal(t, "wr-1",
				pipelineRunID,
			)

			reconciled.Add(1)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, cb).WithStalledAction("reconcile")
	r.reapStalledPipelines(context.Background())
	require.EqualValues(t, 1,
		reconciled.Load())
}

func TestReaper_ReapStalledPipelines_DefaultReconciles(t *testing.T) {
	t.Parallel()

	var reconciled atomic.Int32
	ms := &mockReaperStore{
		listStalledPipelineRunsFn: func(_ context.Context, _ time.Duration) ([]domain.PipelineRun, error) {
			return []domain.PipelineRun{{ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}}, nil
		},
	}
	cb := &mockPipelineCallback{
		reconcileFn: func(_ context.Context, pipelineRunID string) error {
			require.Equal(t, "wr-1",
				pipelineRunID,
			)

			reconciled.Add(1)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, cb)
	require.Equal(t, "reconcile",
		r.stalledAction,
	)

	r.reapStalledPipelines(context.Background())
	require.EqualValues(t, 1,
		reconciled.Load())
}

func TestReaper_WithStalledActionEmptyUsesReconcile(t *testing.T) {
	t.Parallel()

	r := NewReaper(&mockReaperStore{}, time.Second, 30*time.Second, 0, 0, false, nil).WithStalledAction("")
	require.Equal(t, "reconcile",
		r.stalledAction,
	)
}

func TestReaper_ReapStalledPipelines_FailPipeline(t *testing.T) {
	t.Parallel()

	ms := &mockReaperStore{
		listStalledPipelineRunsFn: func(_ context.Context, _ time.Duration) ([]domain.PipelineRun, error) {
			return []domain.PipelineRun{{ID: "wr-1", ProjectID: "proj-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}}, nil
		},
	}
	var ended []domain.PipelineRunEnd
	callback := &mockPipelineCallback{
		endRunsFn: func(_ context.Context, scope store.ProjectScope, ids []string, end domain.PipelineRunEnd) ([]string, error) {
			require.Equal(t, "proj-1", scope.ProjectID())
			require.Equal(t, []string{"wr-1"}, ids)
			ended = append(ended, end)
			return ids, nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, callback).WithStalledAction("fail_pipeline")
	r.reapStalledPipelines(context.Background())

	require.Equal(t, []domain.PipelineRunEnd{{
		Status: domain.WfStatusFailed,
		Error:  "failed by stalled pipeline recovery policy",
		From:   []domain.PipelineRunStatus{domain.WfStatusRunning},
	}}, ended)
}

func TestReaper_RetentionDatabaseClock(t *testing.T) {
	t.Parallel()
	dbNow := time.Date(2020, 3, 1, 12, 0, 0, 0, time.UTC)
	passes := func(ms *mockReaperStore) map[string]time.Time {
		cutoffs := map[string]time.Time{}
		ms.deleteEventTriggersFinishedBeforeFn = func(_ context.Context, before time.Time, _ int) (int64, error) {
			cutoffs["event triggers"] = before
			return 0, nil
		}
		r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil).
			WithEventTriggerRetention(72 * time.Hour)
		r.reapOldEventTriggers(context.Background())
		return cutoffs
	}

	t.Run("DUR-091 event triggers age on the database clock", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, map[string]time.Time{
			"event triggers": dbNow.Add(-72 * time.Hour),
		}, passes(&mockReaperStore{dbNow: dbNow}))
	})

	t.Run("DUR-091 nothing is deleted when the database clock cannot be read", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, passes(&mockReaperStore{dbErr: errors.New("connection refused")}))
	})
}

type reopenBatchReaperStore struct {
	mockReaperStore

	waiting     []store.ApprovalStepMissingApproval
	batchErr    error
	batchIDs    []string
	singleCalls int
}

func (s *reopenBatchReaperStore) ListWaitingStepRunsWithoutWait(
	context.Context, time.Duration, int,
) ([]store.ApprovalStepMissingApproval, error) {
	return s.waiting, nil
}

func (s *reopenBatchReaperStore) ReopenWaitingStepRuns(_ context.Context, ids []string) ([]string, error) {
	s.batchIDs = append([]string(nil), ids...)
	if s.batchErr != nil {
		return nil, s.batchErr
	}
	return ids[:1:1], nil
}

func (s *reopenBatchReaperStore) ReopenWaitingStepRun(context.Context, string) (bool, error) {
	s.singleCalls++
	return true, nil
}

func TestReaper_RepairsWaitingStepsInOneBatch(t *testing.T) {
	t.Parallel()
	st := &reopenBatchReaperStore{waiting: []store.ApprovalStepMissingApproval{
		{StepRunID: "step-1", PipelineRunID: "pipeline-run-1"},
		{StepRunID: "step-2", PipelineRunID: "pipeline-run-2"},
	}}
	r := NewReaper(st, time.Second, 30*time.Second, 0, 0, false, nil)

	r.repairWaitingStepsWithoutWait(context.Background())

	assert.Equal(t, []string{"step-1", "step-2"}, st.batchIDs)
	assert.Zero(t, st.singleCalls)
}

func TestReaper_RepairsWaitingStepsFallsBackToSingleReopens(t *testing.T) {
	t.Parallel()
	st := &reopenBatchReaperStore{
		waiting: []store.ApprovalStepMissingApproval{
			{StepRunID: "step-1", PipelineRunID: "pipeline-run-1"},
			{StepRunID: "step-2", PipelineRunID: "pipeline-run-2"},
		},
		batchErr: assert.AnError,
	}
	r := NewReaper(st, time.Second, 30*time.Second, 0, 0, false, nil)

	r.repairWaitingStepsWithoutWait(context.Background())

	assert.Equal(t, []string{"step-1", "step-2"}, st.batchIDs)
	assert.Equal(t, 2, st.singleCalls)
}
