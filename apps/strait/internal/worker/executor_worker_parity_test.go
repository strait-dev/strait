package worker

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
)

const resultSchemaWantsOK = `{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}`

func schemaJob() *domain.Job {
	job := workerModeJob(3)
	job.ResultSchema = json.RawMessage(resultSchemaWantsOK)
	return job
}

func answeringWorker(output string) *fakeWorkerDispatcher {
	return &fakeWorkerDispatcher{task: &workertask.Result{
		AssignmentID: "answer",
		Status:       workertask.StatusSuccess,
		Output:       json.RawMessage(output),
	}}
}

// A worker's output is held to the job's result schema as an HTTP answer is: a
// mismatch is a failed attempt, never a completed run with the bad result.
func TestExecuteWorkerMode_AppliesResultSchema_WRK180(t *testing.T) {
	t.Parallel()

	t.Run("WRK-180 an output the schema rejects fails the attempt", func(t *testing.T) {
		t.Parallel()
		dispatcher := answeringWorker(`{"ok":"yes"}`)
		ms := &mockExecutorStore{}
		exec, _ := newWorkerModeExecutor(t, ms, dispatcher)

		exec.executeWorkerMode(context.Background(), testRun(1), schemaJob())

		call := requireOnlyStatusTransition(t, ms.statusUpdates(), domain.RunStateRunning, domain.RunStateQueued)
		assert.Contains(t, call.fields["error"], "result does not match the result schema")
		assert.NotContains(t, call.fields, "result")
		assert.Equal(t, domain.WorkerTaskStatusFailed, dispatcher.completeStatus)
	})

	t.Run("WRK-180 an output the schema accepts completes the run", func(t *testing.T) {
		t.Parallel()
		dispatcher := answeringWorker(`{"ok":true}`)
		ms := &mockExecutorStore{}
		exec, _ := newWorkerModeExecutor(t, ms, dispatcher)

		exec.executeWorkerMode(context.Background(), testRun(1), schemaJob())

		requireStatusUpdateTo(t, ms.statusUpdates(), domain.RunStateCompleted)
		assert.Equal(t, domain.WorkerTaskStatusCompleted, dispatcher.completeStatus)
	})

	t.Run("WRK-180 a late or reconnect-reported result is checked too", func(t *testing.T) {
		t.Parallel()
		started := time.Now().Add(-time.Second)
		run := &domain.JobRun{ID: "run-1", JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateRunning, Attempt: 1, StartedAt: &started}
		ms := &mockExecutorStore{
			getRunFn: func(context.Context, string) (*domain.JobRun, error) { return run, nil },
			getJobFn: func(context.Context, string) (*domain.Job, error) { return schemaJob(), nil },
		}
		exec, _ := newWorkerModeExecutor(t, ms, &fakeWorkerDispatcher{})

		taskStatus, err := exec.FinalizeWorkerRunResult(context.Background(), answeredTask(run), workertask.Result{Status: "success", Output: json.RawMessage(`[1]`)})
		require.NoError(t, err)

		assert.Equal(t, domain.WorkerTaskStatusFailed, taskStatus)
		requireOnlyStatusTransition(t, ms.statusUpdates(), domain.RunStateRunning, domain.RunStateQueued)
	})
}

// A job saved without a timeout must reach the worker with time to run in, as an
// HTTP call does, not with a context that has already expired.
func TestExecuteWorkerMode_ZeroTimeoutGuard_WRK181(t *testing.T) {
	t.Parallel()

	dispatcher := &deadlineRecordingDispatcher{fakeWorkerDispatcher: answeringWorker(`{}`)}
	ms := &mockExecutorStore{}
	exec, _ := newWorkerModeExecutor(t, ms, dispatcher)
	job := workerModeJob(3)
	job.TimeoutSecs = 0

	before := time.Now()
	exec.executeWorkerMode(context.Background(), testRun(1), job)

	require.NoError(t, dispatcher.errAtEntry, "the call must not start with an expired context")
	require.True(t, dispatcher.hasDeadline)
	assert.WithinDuration(t, before.Add(defaultExecutorHTTPTimeout), dispatcher.deadline, 5*time.Second)
	requireStatusUpdateTo(t, ms.statusUpdates(), domain.RunStateCompleted)
}

type deadlineRecordingDispatcher struct {
	*fakeWorkerDispatcher

	errAtEntry  error
	deadline    time.Time
	hasDeadline bool
}

func (d *deadlineRecordingDispatcher) WorkerDispatch(ctx context.Context, run *domain.JobRun, job *domain.Job) (*workertask.Result, error) {
	d.errAtEntry = ctx.Err()
	d.deadline, d.hasDeadline = ctx.Deadline()
	return d.fakeWorkerDispatcher.WorkerDispatch(ctx, run, job)
}
