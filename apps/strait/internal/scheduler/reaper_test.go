//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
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

func TestReaper_ReapOldPipelineRuns(t *testing.T) {
	t.Parallel()
	var deleted atomic.Int64
	ms := &mockReaperStore{
		deleteOldPipelineRunsFn: func(_ context.Context, before time.Time, limit int) (int64, error) {
			require.Positive(t, limit)
			require.False(t, before.
				IsZero())

			deleted.Store(3)
			return 3, nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapOldPipelineRuns(context.Background())
	require.EqualValues(t, 3,
		deleted.Load())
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

func TestReaper_ReapOldPipelineRuns_EdgeCases(t *testing.T) {
	t.Parallel()
	t.Run("retention_disabled", func(t *testing.T) {
		t.Parallel()
		var deleteCalls atomic.Int32

		ms := &mockReaperStore{
			deleteOldPipelineRunsFn: func(_ context.Context, _ time.Time, _ int) (int64, error) {
				deleteCalls.Add(1)
				return 0, nil
			},
		}

		r := &Reaper{store: ms, pipelineRetention: 0, deleteBatchLimit: 100}
		r.reapOldPipelineRuns(context.Background())
		require.EqualValues(t, 0,
			deleteCalls.Load())
	})

	t.Run("delete_error", func(t *testing.T) {
		t.Parallel()
		var deleteCalls atomic.Int32

		ms := &mockReaperStore{
			deleteOldPipelineRunsFn: func(_ context.Context, _ time.Time, _ int) (int64, error) {
				deleteCalls.Add(1)
				return 0, errors.New("delete failed")
			},
		}

		r := &Reaper{store: ms, pipelineRetention: time.Hour, deleteBatchLimit: 100}
		r.reapOldPipelineRuns(context.Background())
		require.EqualValues(t, 1,
			deleteCalls.Load())
	})

	t.Run("delete_zero_count", func(t *testing.T) {
		t.Parallel()
		var deleteCalls atomic.Int32

		ms := &mockReaperStore{
			deleteOldPipelineRunsFn: func(_ context.Context, _ time.Time, _ int) (int64, error) {
				deleteCalls.Add(1)
				return 0, nil
			},
		}

		r := &Reaper{store: ms, pipelineRetention: time.Hour, deleteBatchLimit: 100}
		r.reapOldPipelineRuns(context.Background())
		require.EqualValues(t, 1,
			deleteCalls.Load())
	})

	t.Run("negative_retention", func(t *testing.T) {
		t.Parallel()
		var deleteCalls atomic.Int32

		ms := &mockReaperStore{
			deleteOldPipelineRunsFn: func(_ context.Context, _ time.Time, _ int) (int64, error) {
				deleteCalls.Add(1)
				return 0, nil
			},
		}

		r := &Reaper{store: ms, pipelineRetention: -time.Second, deleteBatchLimit: 100}
		r.reapOldPipelineRuns(context.Background())
		require.EqualValues(t, 0,
			deleteCalls.Load())
	})
}

func TestReaper_WithPipelineRetention(t *testing.T) {
	t.Parallel()
	t.Run("sets_positive_retention", func(t *testing.T) {
		t.Parallel()
		ms := &mockReaperStore{}
		r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
		r.WithPipelineRetention(7 * 24 * time.Hour)
		require.Equal(t, 7*
			24*time.Hour,
			r.pipelineRetention,
		)
	})

	t.Run("ignores_zero_retention", func(t *testing.T) {
		t.Parallel()
		ms := &mockReaperStore{}
		r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
		r.WithPipelineRetention(0)
		require.Equal(t, defaultPipelineRetention,

			r.pipelineRetention,
		)
	})

	t.Run("ignores_negative_retention", func(t *testing.T) {
		t.Parallel()
		ms := &mockReaperStore{}
		r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
		r.WithPipelineRetention(-time.Hour)
		require.Equal(t, defaultPipelineRetention,

			r.pipelineRetention,
		)
	})

	t.Run("custom_retention_used_in_reap", func(t *testing.T) {
		t.Parallel()
		var deletedBefore time.Time
		var deleteCalls atomic.Int32

		ms := &mockReaperStore{
			deleteOldPipelineRunsFn: func(_ context.Context, before time.Time, limit int) (int64, error) {
				deletedBefore = before
				deleteCalls.Add(1)
				require.Equal(t, defaultDeleteBatchLimit,

					limit,
				)

				return 5, nil
			},
		}

		customRetention := 3 * 24 * time.Hour
		r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil).
			WithPipelineRetention(customRetention)
		r.reapOldPipelineRuns(context.Background())
		require.EqualValues(t, 1,
			deleteCalls.Load())

		// The before time should be approximately now - 3 days
		expectedBefore := time.Now().Add(-customRetention)
		diff := expectedBefore.Sub(deletedBefore)
		require.False(t, diff <
			-time.Minute ||
			diff >
				time.Minute,
		)
	})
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

// mockNotifierReaperStore composes mockReaperStore with ApprovalNotifierStore and ApprovalReminderStore.
type mockNotifierReaperStore struct {
	mockReaperStore

	deliveryMu sync.Mutex

	listEnabledNotificationChannelsFn             func(ctx context.Context, projectID string) ([]domain.NotificationChannel, error)
	listEnabledNotificationChannelsByProjectIDsFn func(ctx context.Context, projectIDs []string) (map[string][]domain.NotificationChannel, error)
	createNotificationDeliveryFn                  func(ctx context.Context, d *domain.NotificationDelivery) error
	getPipelineRunFn                              func(ctx context.Context, id string) (*domain.PipelineRun, error)
	listApprovalsPastReminderPointFn              func(ctx context.Context) ([]domain.PipelineStepApproval, error)
}

func (m *mockNotifierReaperStore) ListEnabledNotificationChannels(ctx context.Context, projectID string) ([]domain.NotificationChannel, error) {
	if m.listEnabledNotificationChannelsFn != nil {
		return m.listEnabledNotificationChannelsFn(ctx, projectID)
	}
	return nil, nil
}

func (m *mockNotifierReaperStore) ListEnabledNotificationChannelsByProjectIDs(ctx context.Context, projectIDs []string) (map[string][]domain.NotificationChannel, error) {
	if m.listEnabledNotificationChannelsByProjectIDsFn != nil {
		return m.listEnabledNotificationChannelsByProjectIDsFn(ctx, projectIDs)
	}
	result := make(map[string][]domain.NotificationChannel)
	for _, projectID := range projectIDs {
		channels, err := m.ListEnabledNotificationChannels(ctx, projectID)
		if err != nil {
			return nil, err
		}
		result[projectID] = channels
	}
	return result, nil
}

func (m *mockNotifierReaperStore) CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error {
	m.deliveryMu.Lock()
	defer m.deliveryMu.Unlock()
	if m.createNotificationDeliveryFn != nil {
		return m.createNotificationDeliveryFn(ctx, d)
	}
	return nil
}

func (m *mockNotifierReaperStore) GetPipelineRun(ctx context.Context, id string) (*domain.PipelineRun, error) {
	if m.getPipelineRunFn != nil {
		return m.getPipelineRunFn(ctx, id)
	}
	return nil, nil
}

func (m *mockNotifierReaperStore) ListApprovalsPastReminderPoint(ctx context.Context) ([]domain.PipelineStepApproval, error) {
	if m.listApprovalsPastReminderPointFn != nil {
		return m.listApprovalsPastReminderPointFn(ctx)
	}
	return nil, nil
}

func TestReaper_ReapApprovalReminders_SendsReminder(t *testing.T) {
	t.Parallel()
	var deliveries []*domain.NotificationDelivery
	// 60 min total timeout, 58% elapsed (past 50% threshold).
	now := time.Now()
	requested := now.Add(-35 * time.Minute)
	expires := now.Add(25 * time.Minute)
	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.PipelineStepApproval, error) {
			return []domain.PipelineStepApproval{
				{ID: "appr-1", PipelineRunID: "wr-1", PipelineStepRunID: "sr-1", Status: "pending", RequestedAt: requested, ExpiresAt: &expires},
			}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", PipelineID: "wf-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1"}}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
			deliveries = append(deliveries, d)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapApprovalReminders(context.Background())
	require.Len(t, deliveries,
		1)
	assert.Equal(t, domain.
		NotificationEventApprovalReminder,

		deliveries[0].EventType,
	)

	var payload map[string]any
	require.NoError(t,
		json.Unmarshal(deliveries[0].Payload,
			&payload))
	require.False(t, payload["approval_id"] != "appr-1" ||
		payload["pipeline_run_id"] != "wr-1" ||
		payload["pipeline_id"] !=
			"wf-1" || payload["step_run_id"] != "sr-1")
}

func TestReaper_ReapApprovalReminders_BeforeHalfway_NoReminder(t *testing.T) {
	t.Parallel()
	deliveryCalled := false
	// 60 min total, only 17% elapsed -- DB would filter this out.
	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.PipelineStepApproval, error) {
			return nil, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			deliveryCalled = true
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapApprovalReminders(context.Background())
	require.False(t, deliveryCalled)
}

func TestReaper_ReapApprovalReminders_ExactlyHalfway(t *testing.T) {
	t.Parallel()
	var deliveries []*domain.NotificationDelivery
	now := time.Now()
	requested := now.Add(-30 * time.Minute)
	expires := now.Add(30 * time.Minute)
	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.PipelineStepApproval, error) {
			return []domain.PipelineStepApproval{
				{ID: "appr-1", PipelineRunID: "wr-1", PipelineStepRunID: "sr-1", Status: "pending", RequestedAt: requested, ExpiresAt: &expires},
			}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", PipelineID: "wf-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1"}}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
			deliveries = append(deliveries, d)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapApprovalReminders(context.Background())
	require.Len(t, deliveries,
		1)
}

func TestReaper_ReapApprovalReminders_ShortTimeout(t *testing.T) {
	t.Parallel()
	var deliveries []*domain.NotificationDelivery
	// 10 min total, 60% elapsed.
	now := time.Now()
	requested := now.Add(-6 * time.Minute)
	expires := now.Add(4 * time.Minute)
	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.PipelineStepApproval, error) {
			return []domain.PipelineStepApproval{
				{ID: "appr-1", PipelineRunID: "wr-1", PipelineStepRunID: "sr-1", Status: "pending", RequestedAt: requested, ExpiresAt: &expires},
			}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", PipelineID: "wf-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1"}}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
			deliveries = append(deliveries, d)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapApprovalReminders(context.Background())
	require.Len(t, deliveries,
		1)
}

func TestReaper_ReapApprovalReminders_LongTimeout(t *testing.T) {
	t.Parallel()
	var deliveries []*domain.NotificationDelivery
	// 4h total, 62.5% elapsed.
	now := time.Now()
	requested := now.Add(-150 * time.Minute)
	expires := now.Add(90 * time.Minute)
	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.PipelineStepApproval, error) {
			return []domain.PipelineStepApproval{
				{ID: "appr-1", PipelineRunID: "wr-1", PipelineStepRunID: "sr-1", Status: "pending", RequestedAt: requested, ExpiresAt: &expires},
			}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", PipelineID: "wf-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1"}}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
			deliveries = append(deliveries, d)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapApprovalReminders(context.Background())
	require.Len(t, deliveries,
		1)
}

func TestReaper_ReapApprovalReminders_StoreError(t *testing.T) {
	t.Parallel()
	deliveryCalled := false
	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.PipelineStepApproval, error) {
			return nil, errors.New("db down")
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			deliveryCalled = true
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapApprovalReminders(context.Background())
	require.False(t, deliveryCalled)
}

func TestReaper_ReapApprovalReminders_Dedup(t *testing.T) {
	t.Parallel()
	var deliveryCount int
	expires := time.Now().Add(10 * time.Minute)
	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.PipelineStepApproval, error) {
			return []domain.PipelineStepApproval{
				{ID: "appr-1", PipelineRunID: "wr-1", PipelineStepRunID: "sr-1", Status: "pending", ExpiresAt: &expires},
			}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", PipelineID: "wf-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1"}}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			deliveryCount++
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapApprovalReminders(context.Background())
	r.reapApprovalReminders(context.Background())
	require.Equal(t, 1,
		deliveryCount)
}

func TestReaper_ReapApprovalReminders_CachesPipelineAndChannelsPerPoll(t *testing.T) {
	t.Parallel()
	expires := time.Now().Add(10 * time.Minute)
	approvals := []domain.PipelineStepApproval{
		{ID: "appr-1", PipelineRunID: "wr-1", PipelineStepRunID: "sr-1", Status: domain.ApprovalStatusPending, ExpiresAt: &expires},
		{ID: "appr-2", PipelineRunID: "wr-1", PipelineStepRunID: "sr-2", Status: domain.ApprovalStatusPending, ExpiresAt: &expires},
		{ID: "appr-3", PipelineRunID: "wr-1", PipelineStepRunID: "sr-3", Status: domain.ApprovalStatusPending, ExpiresAt: &expires},
	}
	var pipelineLookups atomic.Int32
	var channelLookups atomic.Int32
	var deliveries atomic.Int32
	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.PipelineStepApproval, error) {
			return approvals, nil
		},
		getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			require.Equal(t, "wr-1",
				id)

			pipelineLookups.Add(1)
			return &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", PipelineID: "wf-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, projectID string) ([]domain.NotificationChannel, error) {
			require.Equal(t, "proj-1",
				projectID,
			)

			channelLookups.Add(1)
			return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1"}}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			deliveries.Add(1)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapApprovalReminders(context.Background())
	require.Equal(t, int32(len(approvals)), deliveries.
		Load())
	require.EqualValues(t, 1,
		pipelineLookups.
			Load())
	require.EqualValues(t, 1,
		channelLookups.Load())
}

func TestReaper_ReapApprovalReminders_BulkListsChannelsForMultipleProjects(t *testing.T) {
	t.Parallel()
	expires := time.Now().Add(10 * time.Minute)
	approvals := []domain.PipelineStepApproval{
		{ID: "appr-1", PipelineRunID: "wr-1", PipelineStepRunID: "sr-1", Status: domain.ApprovalStatusPending, ExpiresAt: &expires},
		{ID: "appr-2", PipelineRunID: "wr-2", PipelineStepRunID: "sr-2", Status: domain.ApprovalStatusPending, ExpiresAt: &expires},
		{ID: "appr-3", PipelineRunID: "wr-3", PipelineStepRunID: "sr-3", Status: domain.ApprovalStatusPending, ExpiresAt: &expires},
	}
	var bulkLookups atomic.Int32
	var singleLookups atomic.Int32
	var deliveries atomic.Int32
	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.PipelineStepApproval, error) {
			return approvals, nil
		},
		getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: id, ProjectID: "proj-" + id, PipelineID: "wf-" + id}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			singleLookups.Add(1)
			return nil, nil
		},
		listEnabledNotificationChannelsByProjectIDsFn: func(_ context.Context, projectIDs []string) (map[string][]domain.NotificationChannel, error) {
			bulkLookups.Add(1)
			require.Len(t, projectIDs,
				3)

			result := make(map[string][]domain.NotificationChannel, len(projectIDs))
			for _, projectID := range projectIDs {
				result[projectID] = []domain.NotificationChannel{{ID: "ch-" + projectID, ProjectID: projectID}}
			}
			return result, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			deliveries.Add(1)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapApprovalReminders(context.Background())
	require.Equal(t, int32(len(approvals)), deliveries.
		Load())
	require.EqualValues(t, 1,
		bulkLookups.Load())
	require.EqualValues(t, 0,
		singleLookups.Load())
}

func TestReaper_ReapApprovalReminders_NoApprovals(t *testing.T) {
	t.Parallel()
	deliveryCalled := false
	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.PipelineStepApproval, error) {
			return nil, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			deliveryCalled = true
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapApprovalReminders(context.Background())
	require.False(t, deliveryCalled)
}

func TestReaper_ReapApprovalReminders_SkipsWhenChannelLookupFails(t *testing.T) {
	t.Parallel()

	expires := time.Now().Add(10 * time.Minute)
	var deliveryCalled atomic.Bool
	var singleLookups atomic.Int32
	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.PipelineStepApproval, error) {
			return []domain.PipelineStepApproval{{
				ID:                "appr-channel-error",
				PipelineRunID:     "wr-channel-error",
				PipelineStepRunID: "sr-channel-error",
				Status:            domain.ApprovalStatusPending,
				ExpiresAt:         &expires,
			}}, nil
		},
		getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			require.Equal(t, "wr-channel-error", id)
			return &domain.PipelineRun{
				ID:         id,
				ProjectID:  "proj-channel-error",
				PipelineID: "wf-channel-error",
			}, nil
		},
		listEnabledNotificationChannelsByProjectIDsFn: func(_ context.Context, projectIDs []string) (map[string][]domain.NotificationChannel, error) {
			require.Equal(t, []string{"proj-channel-error"}, projectIDs)
			return map[string][]domain.NotificationChannel{}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, projectID string) ([]domain.NotificationChannel, error) {
			require.Equal(t, "proj-channel-error", projectID)
			singleLookups.Add(1)
			return nil, errors.New("channel lookup failed")
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			deliveryCalled.Store(true)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapApprovalReminders(context.Background())
	require.EqualValues(t, 1, singleLookups.Load())
	require.False(t, deliveryCalled.Load())
}

func BenchmarkReaper_ReapApprovalReminders_ManyProjects(b *testing.B) {
	expires := time.Now().Add(10 * time.Minute)
	const approvalCount = 128
	approvals := make([]domain.PipelineStepApproval, approvalCount)
	pipelineRuns := make(map[string]*domain.PipelineRun, approvalCount)
	for i := range approvalCount {
		pipelineRunID := fmt.Sprintf("wr-%03d", i)
		approvals[i] = domain.PipelineStepApproval{
			ID:                fmt.Sprintf("appr-%03d", i),
			PipelineRunID:     pipelineRunID,
			PipelineStepRunID: fmt.Sprintf("sr-%03d", i),
			Status:            domain.ApprovalStatusPending,
			RequestedAt:       time.Now().Add(-time.Hour),
			ExpiresAt:         &expires,
		}
		pipelineRuns[pipelineRunID] = &domain.PipelineRun{
			ID:         pipelineRunID,
			ProjectID:  fmt.Sprintf("proj-%03d", i),
			PipelineID: fmt.Sprintf("wf-%03d", i),
		}
	}

	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.PipelineStepApproval, error) {
			return approvals, nil
		},
		getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			return pipelineRuns[id], nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, projectID string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{ID: "ch-" + projectID, ProjectID: projectID}}, nil
		},
		listEnabledNotificationChannelsByProjectIDsFn: func(_ context.Context, projectIDs []string) (map[string][]domain.NotificationChannel, error) {
			result := make(map[string][]domain.NotificationChannel, len(projectIDs))
			for _, projectID := range projectIDs {
				result[projectID] = []domain.NotificationChannel{{ID: "ch-" + projectID, ProjectID: projectID}}
			}
			return result, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			return nil
		},
	}

	b.ReportAllocs()
	for b.Loop() {
		r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
		r.reapApprovalReminders(context.Background())
	}
}

func TestReaper_RetentionDatabaseClock(t *testing.T) {
	t.Parallel()
	dbNow := time.Date(2020, 3, 1, 12, 0, 0, 0, time.UTC)
	passes := func(ms *mockReaperStore) map[string]time.Time {
		cutoffs := map[string]time.Time{}
		ms.deleteOldPipelineRunsFn = func(_ context.Context, before time.Time, _ int) (int64, error) {
			cutoffs["pipeline runs"] = before
			return 0, nil
		}
		ms.deleteEventTriggersFinishedBeforeFn = func(_ context.Context, before time.Time, _ int) (int64, error) {
			cutoffs["event triggers"] = before
			return 0, nil
		}
		r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil).
			WithPipelineRetention(48 * time.Hour).WithEventTriggerRetention(72 * time.Hour)
		r.reapOldPipelineRuns(context.Background())
		r.reapOldEventTriggers(context.Background())
		return cutoffs
	}

	t.Run("DUR-091 pipeline runs and event triggers age on the database clock", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, map[string]time.Time{
			"pipeline runs":  dbNow.Add(-48 * time.Hour),
			"event triggers": dbNow.Add(-72 * time.Hour),
		}, passes(&mockReaperStore{dbNow: dbNow}))
	})

	t.Run("DUR-091 nothing is deleted when the database clock cannot be read", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, passes(&mockReaperStore{dbErr: errors.New("connection refused")}))
	})
}
