package worker

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	orcstore "strait/internal/store"
)

func lateWorkerResults(t *testing.T, reader *sdkmetric.ManualReader, state domain.RunStateName) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	var total int64
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "strait_worker_late_results_total" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, point := range sum.DataPoints {
				if attrEq(point.Attributes, "run_state", string(state)) {
					total += point.Value
				}
			}
		}
	}
	return total
}

// answeredTask is the task of the run's current attempt.
func answeredTask(run *domain.JobRun) domain.WorkerTask {
	return domain.WorkerTask{ID: "task-1", RunID: run.ID, ProjectID: run.ProjectID, Attempt: run.Attempt}
}

//nolint:paralleltest // swaps the global meter provider
func TestWorkerResultForAnEndedRun(t *testing.T) {
	reader := setupSnoozeSkippedMetrics(t)
	answered := workertask.Result{AssignmentID: "task-1", Status: workertask.StatusSuccess, Output: json.RawMessage(`{"ok":true}`)}
	failed := workertask.Result{AssignmentID: "task-1", Status: "failed", Error: "boom"}

	for _, state := range []domain.RunStateName{
		domain.RunStateCompleted, domain.RunStateFailed, domain.RunStateDeadLetter, domain.RunStateExpired,
	} {
		t.Run("WRK-191 a result for a "+string(state)+" run changes nothing and is counted", func(t *testing.T) {
			run := testRun(1)
			run.Status = state
			store := &deadlineExecutorStore{mockExecutorStore: &mockExecutorStore{
				getRunFn: func(context.Context, string) (*domain.JobRun, error) { return run, nil },
				getJobFn: func(context.Context, string) (*domain.Job, error) { return workerModeJob(3), nil },
			}}
			exec := newDeadlineExecutor(t, store, nil)
			before := lateWorkerResults(t, reader, state)

			for _, result := range []workertask.Result{answered, failed} {
				status, err := exec.FinalizeWorkerRunResult(context.Background(), answeredTask(run), result)
				require.NoError(t, err)
				want := domain.WorkerTaskStatusCompleted
				if !result.Succeeded() {
					want = domain.WorkerTaskStatusFailed
				}
				assert.Equal(t, want, status, "the worker task closes")
			}

			assert.Empty(t, store.statusUpdates(), "the run does not change")
			assert.Empty(t, store.late, "only a canceled or timed out run keeps the answer")
			assert.Equal(t, before+2, lateWorkerResults(t, reader, state))
		})
	}

	t.Run("WRK-192 a result handed to a waiting dispatch after the run ended closes the task", func(t *testing.T) {
		claimed := testRun(1)
		ended := testRun(1)
		ended.Status = domain.RunStateCanceled
		store := &deadlineExecutorStore{mockExecutorStore: &mockExecutorStore{
			getRunFn: func(context.Context, string) (*domain.JobRun, error) { return ended, nil },
			updateRunStatusFn: func(context.Context, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
				return orcstore.ErrRunConflict
			},
		}}
		dispatcher := &fakeWorkerDispatcher{}
		exec := newDeadlineExecutor(t, store, nil)
		exec.workerDispatcher = dispatcher
		exec.terminalRetryTimeout = -1
		job := workerModeJob(3)
		before := lateWorkerResults(t, reader, domain.RunStateCanceled)

		exec.handleWorkerDispatchResult(context.Background(), claimed, job, defaultExecutionPolicy(job), answered)

		assert.EqualValues(t, 1, dispatcher.completeCalls.Load(), "the worker task closes")
		assert.Equal(t, domain.WorkerTaskStatusCompleted, dispatcher.completeStatus)
		require.NotEmpty(t, store.late)
		assert.JSONEq(t, `{"status":"completed","result":{"ok":true}}`, string(store.late[0]))
		assert.Equal(t, before+1, lateWorkerResults(t, reader, domain.RunStateCanceled))
	})

	t.Run("WRK-192 the write that ends the run closes the task, and one that is refused does not", func(t *testing.T) {
		job := workerModeJob(1)
		for _, tc := range []struct {
			name   string
			result workertask.Result
			rowErr error
			ended  domain.RunStateName
			status domain.WorkerTaskStatus
			closes int32
		}{
			{"success", answered, nil, domain.RunStateCompleted, domain.WorkerTaskStatusCompleted, 0},
			{"failure", failed, nil, domain.RunStateDeadLetter, domain.WorkerTaskStatusFailed, 0},
			{"refused", answered, orcstore.ErrRunConflict, domain.RunStateCompleted, domain.WorkerTaskStatusCompleted, 1},
		} {
			ended := testRun(1)
			ended.Status = domain.RunStateCanceled
			store := &mockExecutorStore{getRunFn: func(context.Context, string) (*domain.JobRun, error) { return ended, nil }}
			completions := &fakeCompletionStore{rowErr: tc.rowErr}
			exec := newCompletionTestExecutor(t, store, completions)
			dispatcher := &fakeWorkerDispatcher{}
			exec.workerDispatcher = dispatcher

			exec.handleWorkerDispatchResult(context.Background(), testRun(1), job, defaultExecutionPolicy(job), tc.result)

			require.NotEmpty(t, completions.moves, tc.name)
			move := completions.moves[0]
			assert.Equal(t, tc.ended, move.To, tc.name)
			assert.Equal(t, &orcstore.AnsweredTask{ID: "task-1", Status: tc.status}, move.Task, tc.name)
			assert.Equal(t, tc.closes, dispatcher.completeCalls.Load(), "%s: closed on its own", tc.name)
		}
	})

	t.Run("WRK-192 a write that failed with the run still running leaves the task to the sweep", func(t *testing.T) {
		running := testRun(1)
		store := &deadlineExecutorStore{mockExecutorStore: &mockExecutorStore{
			getRunFn: func(context.Context, string) (*domain.JobRun, error) { return running, nil },
			updateRunStatusFn: func(context.Context, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
				return orcstore.ErrRunConflict
			},
		}}
		dispatcher := &fakeWorkerDispatcher{}
		exec := newDeadlineExecutor(t, store, nil)
		exec.workerDispatcher = dispatcher
		exec.terminalRetryTimeout = -1
		job := workerModeJob(3)

		exec.handleWorkerDispatchResult(context.Background(), testRun(1), job, defaultExecutionPolicy(job), answered)

		assert.Zero(t, dispatcher.completeCalls.Load())
	})
}
