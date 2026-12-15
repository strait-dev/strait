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

func TestReaper_ReapOldWorkflowRuns(t *testing.T) {
	t.Parallel()
	var deleted atomic.Int64
	ms := &mockReaperStore{
		deleteOldWorkflowRunsFn: func(_ context.Context, before time.Time, limit int) (int64, error) {
			require.Positive(t, limit)
			require.False(t, before.
				IsZero())

			deleted.Store(3)
			return 3, nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reapOldWorkflowRuns(context.Background())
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

func TestReaper_ReapOldWorkflowRuns_EdgeCases(t *testing.T) {
	t.Parallel()
	t.Run("retention_disabled", func(t *testing.T) {
		t.Parallel()
		var deleteCalls atomic.Int32

		ms := &mockReaperStore{
			deleteOldWorkflowRunsFn: func(_ context.Context, _ time.Time, _ int) (int64, error) {
				deleteCalls.Add(1)
				return 0, nil
			},
		}

		r := &Reaper{store: ms, workflowRetention: 0, deleteBatchLimit: 100}
		r.reapOldWorkflowRuns(context.Background())
		require.EqualValues(t, 0,
			deleteCalls.Load())
	})

	t.Run("delete_error", func(t *testing.T) {
		t.Parallel()
		var deleteCalls atomic.Int32

		ms := &mockReaperStore{
			deleteOldWorkflowRunsFn: func(_ context.Context, _ time.Time, _ int) (int64, error) {
				deleteCalls.Add(1)
				return 0, errors.New("delete failed")
			},
		}

		r := &Reaper{store: ms, workflowRetention: time.Hour, deleteBatchLimit: 100}
		r.reapOldWorkflowRuns(context.Background())
		require.EqualValues(t, 1,
			deleteCalls.Load())
	})

	t.Run("delete_zero_count", func(t *testing.T) {
		t.Parallel()
		var deleteCalls atomic.Int32

		ms := &mockReaperStore{
			deleteOldWorkflowRunsFn: func(_ context.Context, _ time.Time, _ int) (int64, error) {
				deleteCalls.Add(1)
				return 0, nil
			},
		}

		r := &Reaper{store: ms, workflowRetention: time.Hour, deleteBatchLimit: 100}
		r.reapOldWorkflowRuns(context.Background())
		require.EqualValues(t, 1,
			deleteCalls.Load())
	})

	t.Run("negative_retention", func(t *testing.T) {
		t.Parallel()
		var deleteCalls atomic.Int32

		ms := &mockReaperStore{
			deleteOldWorkflowRunsFn: func(_ context.Context, _ time.Time, _ int) (int64, error) {
				deleteCalls.Add(1)
				return 0, nil
			},
		}

		r := &Reaper{store: ms, workflowRetention: -time.Second, deleteBatchLimit: 100}
		r.reapOldWorkflowRuns(context.Background())
		require.EqualValues(t, 0,
			deleteCalls.Load())
	})
}

func TestReaper_WithWorkflowRetention(t *testing.T) {
	t.Parallel()
	t.Run("sets_positive_retention", func(t *testing.T) {
		t.Parallel()
		ms := &mockReaperStore{}
		r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
		r.WithWorkflowRetention(7 * 24 * time.Hour)
		require.Equal(t, 7*
			24*time.Hour,
			r.workflowRetention,
		)
	})

	t.Run("ignores_zero_retention", func(t *testing.T) {
		t.Parallel()
		ms := &mockReaperStore{}
		r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
		r.WithWorkflowRetention(0)
		require.Equal(t, defaultWorkflowRetention,

			r.workflowRetention,
		)
	})

	t.Run("ignores_negative_retention", func(t *testing.T) {
		t.Parallel()
		ms := &mockReaperStore{}
		r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
		r.WithWorkflowRetention(-time.Hour)
		require.Equal(t, defaultWorkflowRetention,

			r.workflowRetention,
		)
	})

	t.Run("custom_retention_used_in_reap", func(t *testing.T) {
		t.Parallel()
		var deletedBefore time.Time
		var deleteCalls atomic.Int32

		ms := &mockReaperStore{
			deleteOldWorkflowRunsFn: func(_ context.Context, before time.Time, limit int) (int64, error) {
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
			WithWorkflowRetention(customRetention)
		r.reapOldWorkflowRuns(context.Background())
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

func TestReapInconsistentEventTriggers_WorkflowStepReconciled(t *testing.T) {
	t.Parallel()

	var onEventCalled bool
	ms := &mockReaperStore{
		listReceivedEventTriggersWithStaleStepsFn: func(_ context.Context) ([]domain.EventTrigger, error) {
			return []domain.EventTrigger{
				{
					ID:                "evt-stale",
					SourceType:        domain.EventSourceWorkflowStep,
					TriggerType:       domain.TriggerTypeEvent,
					WorkflowRunID:     "wfr-1",
					WorkflowStepRunID: "wsr-1",
					Status:            domain.EventTriggerStatusReceived,
				},
			}, nil
		},
	}

	wfCb := &mockWorkflowCallback{
		onEventReceivedFn: func(_ context.Context, _ *domain.EventTrigger) error {
			onEventCalled = true
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.workflowCallback = wfCb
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
					SourceType:        domain.EventSourceWorkflowStep,
					TriggerType:       domain.TriggerTypeSleep,
					WorkflowRunID:     "wfr-1",
					WorkflowStepRunID: "wsr-1",
					Status:            domain.EventTriggerStatusReceived,
				},
			}, nil
		},
	}

	wfCb := &mockWorkflowCallback{
		onStepCompletedFn: func(_ context.Context, _ string, _ string) {
			onStepCompletedCalled = true
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.workflowCallback = wfCb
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
					SourceType:        domain.EventSourceWorkflowStep,
					TriggerType:       domain.TriggerTypeEvent,
					WorkflowRunID:     "wfr-1",
					WorkflowStepRunID: "wsr-1",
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

	wfCb := &mockWorkflowCallback{
		onEventReceivedFn: func(_ context.Context, _ *domain.EventTrigger) error {
			return errors.New("callback failed")
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.workflowCallback = wfCb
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

func TestReaper_ReapStalledWorkflows_Reconcile(t *testing.T) {
	t.Parallel()

	var reconciled atomic.Int32
	ms := &mockReaperStore{
		listStalledWorkflowRunsFn: func(_ context.Context, _ time.Duration) ([]domain.WorkflowRun, error) {
			return []domain.WorkflowRun{{ID: "wr-1", WorkflowID: "wf-1", Status: domain.WfStatusRunning}}, nil
		},
	}
	cb := &mockWorkflowCallback{
		reconcileFn: func(_ context.Context, workflowRunID string) error {
			require.Equal(t, "wr-1",
				workflowRunID,
			)

			reconciled.Add(1)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, cb).WithStalledAction("reconcile")
	r.reapStalledWorkflows(context.Background())
	require.EqualValues(t, 1,
		reconciled.Load())
}

func TestReaper_ReapStalledWorkflows_DefaultReconciles(t *testing.T) {
	t.Parallel()

	var reconciled atomic.Int32
	ms := &mockReaperStore{
		listStalledWorkflowRunsFn: func(_ context.Context, _ time.Duration) ([]domain.WorkflowRun, error) {
			return []domain.WorkflowRun{{ID: "wr-1", WorkflowID: "wf-1", Status: domain.WfStatusRunning}}, nil
		},
	}
	cb := &mockWorkflowCallback{
		reconcileFn: func(_ context.Context, workflowRunID string) error {
			require.Equal(t, "wr-1",
				workflowRunID,
			)

			reconciled.Add(1)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, cb)
	require.Equal(t, "reconcile",
		r.stalledAction,
	)

	r.reapStalledWorkflows(context.Background())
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

func TestReaper_ReapStalledWorkflows_FailWorkflow(t *testing.T) {
	t.Parallel()

	ms := &mockReaperStore{
		listStalledWorkflowRunsFn: func(_ context.Context, _ time.Duration) ([]domain.WorkflowRun, error) {
			return []domain.WorkflowRun{{ID: "wr-1", ProjectID: "proj-1", WorkflowID: "wf-1", Status: domain.WfStatusRunning}}, nil
		},
	}
	var ended []domain.WorkflowRunEnd
	callback := &mockWorkflowCallback{
		endRunsFn: func(_ context.Context, scope store.ProjectScope, ids []string, end domain.WorkflowRunEnd) ([]string, error) {
			require.Equal(t, "proj-1", scope.ProjectID())
			require.Equal(t, []string{"wr-1"}, ids)
			ended = append(ended, end)
			return ids, nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, callback).WithStalledAction("fail_workflow")
	r.reapStalledWorkflows(context.Background())

	require.Equal(t, []domain.WorkflowRunEnd{{
		Status: domain.WfStatusFailed,
		Error:  "failed by stalled workflow recovery policy",
		From:   []domain.WorkflowRunStatus{domain.WfStatusRunning},
	}}, ended)
}

// mockNotifierReaperStore composes mockReaperStore with ApprovalNotifierStore and ApprovalReminderStore.
type mockNotifierReaperStore struct {
	mockReaperStore

	deliveryMu sync.Mutex

	listEnabledNotificationChannelsFn             func(ctx context.Context, projectID string) ([]domain.NotificationChannel, error)
	listEnabledNotificationChannelsByProjectIDsFn func(ctx context.Context, projectIDs []string) (map[string][]domain.NotificationChannel, error)
	createNotificationDeliveryFn                  func(ctx context.Context, d *domain.NotificationDelivery) error
	getWorkflowRunFn                              func(ctx context.Context, id string) (*domain.WorkflowRun, error)
	getWorkflowRunsByIDsFn                        func(ctx context.Context, ids []string) (map[string]*domain.WorkflowRun, error)
	listApprovalsPastReminderPointFn              func(ctx context.Context) ([]domain.WorkflowStepApproval, error)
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

func (m *mockNotifierReaperStore) GetWorkflowRun(ctx context.Context, id string) (*domain.WorkflowRun, error) {
	if m.getWorkflowRunFn != nil {
		return m.getWorkflowRunFn(ctx, id)
	}
	return nil, nil
}

func (m *mockNotifierReaperStore) GetWorkflowRunsByIDs(ctx context.Context, ids []string) (map[string]*domain.WorkflowRun, error) {
	if m.getWorkflowRunsByIDsFn != nil {
		return m.getWorkflowRunsByIDsFn(ctx, ids)
	}
	result := make(map[string]*domain.WorkflowRun, len(ids))
	for _, id := range ids {
		if m.getWorkflowRunFn == nil {
			continue
		}
		run, err := m.getWorkflowRunFn(ctx, id)
		if err != nil {
			return nil, err
		}
		if run != nil {
			result[id] = run
		}
	}
	return result, nil
}

func (m *mockNotifierReaperStore) ListApprovalsPastReminderPoint(ctx context.Context) ([]domain.WorkflowStepApproval, error) {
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
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.WorkflowStepApproval, error) {
			return []domain.WorkflowStepApproval{
				{ID: "appr-1", WorkflowRunID: "wr-1", WorkflowStepRunID: "sr-1", Status: "pending", RequestedAt: requested, ExpiresAt: &expires},
			}, nil
		},
		getWorkflowRunFn: func(_ context.Context, _ string) (*domain.WorkflowRun, error) {
			return &domain.WorkflowRun{ID: "wr-1", ProjectID: "proj-1", WorkflowID: "wf-1"}, nil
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
		payload["workflow_run_id"] != "wr-1" ||
		payload["workflow_id"] !=
			"wf-1" || payload["step_run_id"] != "sr-1")
}

func TestReaper_ReapApprovalReminders_BeforeHalfway_NoReminder(t *testing.T) {
	t.Parallel()
	deliveryCalled := false
	// 60 min total, only 17% elapsed -- DB would filter this out.
	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.WorkflowStepApproval, error) {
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
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.WorkflowStepApproval, error) {
			return []domain.WorkflowStepApproval{
				{ID: "appr-1", WorkflowRunID: "wr-1", WorkflowStepRunID: "sr-1", Status: "pending", RequestedAt: requested, ExpiresAt: &expires},
			}, nil
		},
		getWorkflowRunFn: func(_ context.Context, _ string) (*domain.WorkflowRun, error) {
			return &domain.WorkflowRun{ID: "wr-1", ProjectID: "proj-1", WorkflowID: "wf-1"}, nil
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
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.WorkflowStepApproval, error) {
			return []domain.WorkflowStepApproval{
				{ID: "appr-1", WorkflowRunID: "wr-1", WorkflowStepRunID: "sr-1", Status: "pending", RequestedAt: requested, ExpiresAt: &expires},
			}, nil
		},
		getWorkflowRunFn: func(_ context.Context, _ string) (*domain.WorkflowRun, error) {
			return &domain.WorkflowRun{ID: "wr-1", ProjectID: "proj-1", WorkflowID: "wf-1"}, nil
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
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.WorkflowStepApproval, error) {
			return []domain.WorkflowStepApproval{
				{ID: "appr-1", WorkflowRunID: "wr-1", WorkflowStepRunID: "sr-1", Status: "pending", RequestedAt: requested, ExpiresAt: &expires},
			}, nil
		},
		getWorkflowRunFn: func(_ context.Context, _ string) (*domain.WorkflowRun, error) {
			return &domain.WorkflowRun{ID: "wr-1", ProjectID: "proj-1", WorkflowID: "wf-1"}, nil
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
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.WorkflowStepApproval, error) {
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
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.WorkflowStepApproval, error) {
			return []domain.WorkflowStepApproval{
				{ID: "appr-1", WorkflowRunID: "wr-1", WorkflowStepRunID: "sr-1", Status: "pending", ExpiresAt: &expires},
			}, nil
		},
		getWorkflowRunFn: func(_ context.Context, _ string) (*domain.WorkflowRun, error) {
			return &domain.WorkflowRun{ID: "wr-1", ProjectID: "proj-1", WorkflowID: "wf-1"}, nil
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

func TestReaper_ReapApprovalReminders_CachesWorkflowAndChannelsPerPoll(t *testing.T) {
	t.Parallel()
	expires := time.Now().Add(10 * time.Minute)
	approvals := []domain.WorkflowStepApproval{
		{ID: "appr-1", WorkflowRunID: "wr-1", WorkflowStepRunID: "sr-1", Status: domain.ApprovalStatusPending, ExpiresAt: &expires},
		{ID: "appr-2", WorkflowRunID: "wr-1", WorkflowStepRunID: "sr-2", Status: domain.ApprovalStatusPending, ExpiresAt: &expires},
		{ID: "appr-3", WorkflowRunID: "wr-1", WorkflowStepRunID: "sr-3", Status: domain.ApprovalStatusPending, ExpiresAt: &expires},
	}
	var workflowLookups atomic.Int32
	var channelLookups atomic.Int32
	var deliveries atomic.Int32
	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.WorkflowStepApproval, error) {
			return approvals, nil
		},
		getWorkflowRunFn: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
			require.Equal(t, "wr-1",
				id)

			workflowLookups.Add(1)
			return &domain.WorkflowRun{ID: "wr-1", ProjectID: "proj-1", WorkflowID: "wf-1"}, nil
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
		workflowLookups.
			Load())
	require.EqualValues(t, 1,
		channelLookups.Load())
}

func TestReaper_ReapApprovalReminders_BulkListsChannelsForMultipleProjects(t *testing.T) {
	t.Parallel()
	expires := time.Now().Add(10 * time.Minute)
	approvals := []domain.WorkflowStepApproval{
		{ID: "appr-1", WorkflowRunID: "wr-1", WorkflowStepRunID: "sr-1", Status: domain.ApprovalStatusPending, ExpiresAt: &expires},
		{ID: "appr-2", WorkflowRunID: "wr-2", WorkflowStepRunID: "sr-2", Status: domain.ApprovalStatusPending, ExpiresAt: &expires},
		{ID: "appr-3", WorkflowRunID: "wr-3", WorkflowStepRunID: "sr-3", Status: domain.ApprovalStatusPending, ExpiresAt: &expires},
	}
	var bulkLookups atomic.Int32
	var singleLookups atomic.Int32
	var deliveries atomic.Int32
	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.WorkflowStepApproval, error) {
			return approvals, nil
		},
		getWorkflowRunFn: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
			return &domain.WorkflowRun{ID: id, ProjectID: "proj-" + id, WorkflowID: "wf-" + id}, nil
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
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.WorkflowStepApproval, error) {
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
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.WorkflowStepApproval, error) {
			return []domain.WorkflowStepApproval{{
				ID:                "appr-channel-error",
				WorkflowRunID:     "wr-channel-error",
				WorkflowStepRunID: "sr-channel-error",
				Status:            domain.ApprovalStatusPending,
				ExpiresAt:         &expires,
			}}, nil
		},
		getWorkflowRunFn: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
			require.Equal(t, "wr-channel-error", id)
			return &domain.WorkflowRun{
				ID:         id,
				ProjectID:  "proj-channel-error",
				WorkflowID: "wf-channel-error",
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
	approvals := make([]domain.WorkflowStepApproval, approvalCount)
	workflowRuns := make(map[string]*domain.WorkflowRun, approvalCount)
	for i := range approvalCount {
		workflowRunID := fmt.Sprintf("wr-%03d", i)
		approvals[i] = domain.WorkflowStepApproval{
			ID:                fmt.Sprintf("appr-%03d", i),
			WorkflowRunID:     workflowRunID,
			WorkflowStepRunID: fmt.Sprintf("sr-%03d", i),
			Status:            domain.ApprovalStatusPending,
			RequestedAt:       time.Now().Add(-time.Hour),
			ExpiresAt:         &expires,
		}
		workflowRuns[workflowRunID] = &domain.WorkflowRun{
			ID:         workflowRunID,
			ProjectID:  fmt.Sprintf("proj-%03d", i),
			WorkflowID: fmt.Sprintf("wf-%03d", i),
		}
	}

	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(_ context.Context) ([]domain.WorkflowStepApproval, error) {
			return approvals, nil
		},
		getWorkflowRunFn: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
			return workflowRuns[id], nil
		},
		getWorkflowRunsByIDsFn: func(_ context.Context, _ []string) (map[string]*domain.WorkflowRun, error) {
			return workflowRuns, nil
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
		ms.deleteOldWorkflowRunsFn = func(_ context.Context, before time.Time, _ int) (int64, error) {
			cutoffs["workflow runs"] = before
			return 0, nil
		}
		ms.deleteEventTriggersFinishedBeforeFn = func(_ context.Context, before time.Time, _ int) (int64, error) {
			cutoffs["event triggers"] = before
			return 0, nil
		}
		r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil).
			WithWorkflowRetention(48 * time.Hour).WithEventTriggerRetention(72 * time.Hour)
		r.reapOldWorkflowRuns(context.Background())
		r.reapOldEventTriggers(context.Background())
		return cutoffs
	}

	t.Run("DUR-091 workflow runs and event triggers age on the database clock", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, map[string]time.Time{
			"workflow runs":  dbNow.Add(-48 * time.Hour),
			"event triggers": dbNow.Add(-72 * time.Hour),
		}, passes(&mockReaperStore{dbNow: dbNow}))
	})

	t.Run("DUR-091 nothing is deleted when the database clock cannot be read", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, passes(&mockReaperStore{dbErr: errors.New("connection refused")}))
	})
}

func TestReaper_ApprovalReminderRunsBatchesLookups(t *testing.T) {
	t.Parallel()
	approvals := []domain.WorkflowStepApproval{
		{ID: "appr-1", WorkflowRunID: "wr-1"},
		{ID: "appr-2", WorkflowRunID: "wr-1"},
		{ID: "appr-3", WorkflowRunID: "wr-2"},
		{ID: "sent", WorkflowRunID: "wr-gone"},
	}
	var requested []string
	singleCalls := 0
	ms := &mockNotifierReaperStore{
		getWorkflowRunsByIDsFn: func(_ context.Context, ids []string) (map[string]*domain.WorkflowRun, error) {
			requested = append([]string(nil), ids...)
			return map[string]*domain.WorkflowRun{
				"wr-1": {ID: "wr-1", ProjectID: "proj-1", WorkflowID: "wf-1"},
				"wr-2": {ID: "wr-2", ProjectID: "proj-2", WorkflowID: "wf-2"},
			}, nil
		},
		getWorkflowRunFn: func(context.Context, string) (*domain.WorkflowRun, error) {
			singleCalls++
			return nil, assert.AnError
		},
	}
	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.reminderSent["sent"] = time.Now().Add(time.Hour)

	runs, projects := r.approvalReminderRuns(context.Background(), approvals)

	assert.Equal(t, []string{"wr-1", "wr-2"}, requested)
	assert.Zero(t, singleCalls)
	assert.Len(t, runs, 2)
	assert.Equal(t, []string{"proj-1", "proj-2"}, projects)
}

func TestReaper_ApprovalReminderRunsFallsBackToSingleReads(t *testing.T) {
	t.Parallel()
	approvals := []domain.WorkflowStepApproval{{ID: "appr-1", WorkflowRunID: "wr-1"}}
	ms := &mockNotifierReaperStore{
		getWorkflowRunsByIDsFn: func(context.Context, []string) (map[string]*domain.WorkflowRun, error) {
			return nil, assert.AnError
		},
		getWorkflowRunFn: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
			return &domain.WorkflowRun{ID: id, ProjectID: "proj-1", WorkflowID: "wf-1"}, nil
		},
	}
	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)

	runs, projects := r.approvalReminderRuns(context.Background(), approvals)
	require.Len(t, runs, 1)
	assert.Equal(t, "wr-1", runs["wr-1"].ID)
	assert.Equal(t, []string{"proj-1"}, projects)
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
		{StepRunID: "step-1", WorkflowRunID: "wf-run-1"},
		{StepRunID: "step-2", WorkflowRunID: "wf-run-2"},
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
			{StepRunID: "step-1", WorkflowRunID: "wf-run-1"},
			{StepRunID: "step-2", WorkflowRunID: "wf-run-2"},
		},
		batchErr: assert.AnError,
	}
	r := NewReaper(st, time.Second, 30*time.Second, 0, 0, false, nil)

	r.repairWaitingStepsWithoutWait(context.Background())

	assert.Equal(t, []string{"step-1", "step-2"}, st.batchIDs)
	assert.Equal(t, 2, st.singleCalls)
}
