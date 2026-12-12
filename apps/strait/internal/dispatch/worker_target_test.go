package dispatch

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	workergrpc "strait/internal/api/grpc"
	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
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
	key, _ := workergrpc.IdempotencyKeyFromContext(ctx)
	w.keys = append(w.keys, key)
	w.payloads = append(w.payloads, string(run.Payload))
	if n := len(w.keys); n <= len(w.errs) && w.errs[n-1] != nil {
		return nil, w.errs[n-1]
	}
	return w.task, nil
}

func workerTargetFor(workers Workers) *WorkerTarget {
	return &WorkerTarget{Workers: workers, Run: &domain.JobRun{ID: "run-1"}, Job: &domain.Job{ID: "job-1"}}
}

func TestWorkerTarget(t *testing.T) {
	t.Parallel()

	t.Run("DISP-008 no connected worker is its own error and nothing was answered", func(t *testing.T) {
		t.Parallel()
		workers := &scriptedWorkers{errs: []error{workergrpc.ErrNoWorkerAvailable}}

		result, err := Call(context.Background(), workerTargetFor(workers), nil, testOptions())

		require.ErrorIs(t, err, ErrNoWorkerAvailable)
		assert.Nil(t, result.WorkerTask)
	})

	t.Run("DISP-109 a worker lost while the call is pending is unreachable and the retry keeps the key", func(t *testing.T) {
		t.Parallel()
		workers := &scriptedWorkers{errs: []error{workergrpc.ErrWorkerTaskRequeued}, task: &workertask.Result{Status: workertask.StatusSuccess}}
		target := workerTargetFor(workers)

		_, err := Call(context.Background(), target, nil, testOptions())
		require.ErrorIs(t, err, ErrTargetUnreachable)
		require.ErrorIs(t, err, workergrpc.ErrWorkerTaskRequeued)

		retry := testOptions()
		retry.Attempt = 2
		_, err = Call(context.Background(), target, nil, retry)
		require.NoError(t, err)
		assert.Equal(t, []string{testOptions().Key, testOptions().Key}, workers.keys)
	})

	t.Run("a successful task returns its output and result", func(t *testing.T) {
		t.Parallel()
		task := &workertask.Result{AssignmentID: "task-1", Status: workertask.StatusSuccess, Output: json.RawMessage(`{"ok":true}`)}
		workers := &scriptedWorkers{task: task}

		result, err := Call(context.Background(), workerTargetFor(workers), []byte(`{"in":1}`), testOptions())

		require.NoError(t, err)
		assert.Same(t, task, result.WorkerTask)
		assert.JSONEq(t, `{"ok":true}`, string(result.Output))
		assert.Equal(t, []string{`{"in":1}`}, workers.payloads)
	})

	t.Run("a failed task is a rejection that keeps the worker's message and result", func(t *testing.T) {
		t.Parallel()
		task := &workertask.Result{AssignmentID: "task-1", Status: "failed", Error: "card declined", Output: json.RawMessage(`{"partial":1}`)}
		workers := &scriptedWorkers{task: task}

		result, err := Call(context.Background(), workerTargetFor(workers), nil, testOptions())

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
