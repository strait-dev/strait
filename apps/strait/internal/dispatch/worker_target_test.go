package dispatch

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/workers"
)

// scriptedWorkers is a worker plane that answers every call with task, unless
// errs scripts an error for it.
type scriptedWorkers struct {
	errs []error
	task *workertask.Result

	keys     []string
	payloads []string
}

func (w *scriptedWorkers) WorkerDispatch(ctx context.Context, run *domain.JobRun, _ *domain.Job) (*workertask.Result, error) {
	key, _ := workers.IdempotencyKeyFromContext(ctx)
	w.keys = append(w.keys, key)
	w.payloads = append(w.payloads, string(run.Payload))
	if n := len(w.keys); n <= len(w.errs) && w.errs[n-1] != nil {
		return nil, w.errs[n-1]
	}
	return w.task, nil
}

func workerTargetFor(plane Workers) *WorkerTarget {
	return &WorkerTarget{Workers: plane, Run: &domain.JobRun{ID: "run-1"}, Job: &domain.Job{ID: "job-1"}}
}

func TestWorkerTarget(t *testing.T) {
	t.Parallel()

	t.Run("DISP-008 no connected worker is its own error and nothing was answered", func(t *testing.T) {
		t.Parallel()
		plane := &scriptedWorkers{errs: []error{workers.ErrNoWorkerAvailable}}

		result, err := Call(context.Background(), workerTargetFor(plane), nil, testOptions())

		require.ErrorIs(t, err, ErrNoWorkerAvailable)
		assert.Nil(t, result.WorkerTask)
	})

	t.Run("DISP-109 a worker lost while the call is pending is unreachable and the retry keeps the key", func(t *testing.T) {
		t.Parallel()
		plane := &scriptedWorkers{errs: []error{workers.ErrWorkerTaskRequeued}, task: &workertask.Result{Status: workertask.StatusSuccess}}
		target := workerTargetFor(plane)

		_, err := Call(context.Background(), target, nil, testOptions())
		require.ErrorIs(t, err, ErrTargetUnreachable)
		require.ErrorIs(t, err, workers.ErrWorkerTaskRequeued)

		retry := testOptions()
		retry.Attempt = 2
		_, err = Call(context.Background(), target, nil, retry)
		require.NoError(t, err)
		assert.Equal(t, []string{testOptions().Key, testOptions().Key}, plane.keys)
	})

	t.Run("DUR-378 a worker lost with the call is told from one that never got it", func(t *testing.T) {
		t.Parallel()
		_, err := Call(context.Background(), workerTargetFor(&scriptedWorkers{errs: []error{workers.ErrWorkerLost}}), nil, testOptions())
		require.ErrorIs(t, err, ErrWorkerLost)
		require.ErrorIs(t, err, ErrTargetUnreachable)
		_, err = Call(context.Background(), workerTargetFor(&scriptedWorkers{errs: []error{workers.ErrWorkerGone}}), nil, testOptions())
		require.NotErrorIs(t, err, ErrWorkerLost)
		require.ErrorIs(t, err, ErrTargetUnreachable)
	})

	t.Run("WRK-251 a call that reached no worker was not sent and is not an unreachable target", func(t *testing.T) {
		t.Parallel()
		refused := fmt.Errorf("%w: %w", workers.ErrCallNotSent, workers.ErrNoWorkerForQueue)
		result, err := Call(context.Background(), workerTargetFor(&scriptedWorkers{errs: []error{refused}}), nil, testOptions())
		require.ErrorIs(t, err, ErrCallNotSent, "WRK-251")
		require.NotErrorIs(t, err, ErrTargetUnreachable)
		assert.True(t, result.NotSent)
	})

	t.Run("WRK-063 no worker for the job is a missing worker of its own kind", func(t *testing.T) {
		t.Parallel()
		_, err := Call(context.Background(), workerTargetFor(&scriptedWorkers{errs: []error{workers.ErrNoWorkerForJob}}), nil, testOptions())
		require.ErrorIs(t, err, ErrNoWorkerForJob)
		require.ErrorIs(t, err, ErrNoWorkerAvailable)
		require.NotErrorIs(t, err, ErrTargetUnreachable)
	})

	t.Run("WRK-124 a worker that is gone is unreachable and the run was not requeued", func(t *testing.T) {
		t.Parallel()
		_, err := Call(context.Background(), workerTargetFor(&scriptedWorkers{errs: []error{workers.ErrWorkerGone}}), nil, testOptions())
		require.ErrorIs(t, err, ErrTargetUnreachable)
		require.NotErrorIs(t, err, ErrCallRequeued)
	})

	t.Run("a successful task returns its output and result", func(t *testing.T) {
		t.Parallel()
		task := &workertask.Result{AssignmentID: "task-1", Status: workertask.StatusSuccess, Output: json.RawMessage(`{"ok":true}`)}
		plane := &scriptedWorkers{task: task}

		result, err := Call(context.Background(), workerTargetFor(plane), []byte(`{"in":1}`), testOptions())

		require.NoError(t, err)
		assert.Same(t, task, result.WorkerTask)
		assert.JSONEq(t, `{"ok":true}`, string(result.Output))
		assert.Equal(t, []string{`{"in":1}`}, plane.payloads)
	})

	t.Run("a failed task is a rejection that keeps the worker's message and result", func(t *testing.T) {
		t.Parallel()
		task := &workertask.Result{AssignmentID: "task-1", Status: "failed", Error: "card declined", Output: json.RawMessage(`{"partial":1}`)}
		plane := &scriptedWorkers{task: task}

		result, err := Call(context.Background(), workerTargetFor(plane), nil, testOptions())

		rejected := requireRejected(t, err)
		assert.Zero(t, rejected.Status)
		assert.Equal(t, "card declined", rejected.Error())
		assert.True(t, rejected.Retryable())
		assert.Same(t, task, result.WorkerTask)
		assert.Empty(t, result.Output)
	})

	t.Run("an empty answer is a failed task, not a missing worker", func(t *testing.T) {
		t.Parallel()

		result, err := Call(context.Background(), workerTargetFor(&scriptedWorkers{}), nil, testOptions())

		assert.Equal(t, "worker returned malformed or empty result", requireRejected(t, err).Error())
		assert.Equal(t, &workertask.Result{}, result.WorkerTask)
	})
}
