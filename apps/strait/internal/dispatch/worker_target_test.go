package dispatch

import (
	"context"
	"encoding/json"
	"testing"

	workergrpc "strait/internal/api/grpc"
	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// scriptedWorkers is a worker plane with one scripted answer per call.
type scriptedWorkers struct {
	errs           []error
	status, reason string
	output         json.RawMessage

	keys     []string
	payloads []string
}

func (w *scriptedWorkers) WorkerDispatch(ctx context.Context, run *domain.JobRun, _ *domain.Job) (any, error) {
	key, _ := workergrpc.IdempotencyKeyFromContext(ctx)
	w.keys = append(w.keys, key)
	w.payloads = append(w.payloads, string(run.Payload))
	if n := len(w.keys); n <= len(w.errs) && w.errs[n-1] != nil {
		return nil, w.errs[n-1]
	}
	return "task-handle", nil
}

func (w *scriptedWorkers) ResultStatus(any) string          { return w.status }
func (w *scriptedWorkers) ResultError(any) string           { return w.reason }
func (w *scriptedWorkers) ResultOutput(any) json.RawMessage { return w.output }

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
		assert.False(t, result.Answered)
	})

	t.Run("DISP-109 a worker lost while the call is pending is unreachable and the retry keeps the key", func(t *testing.T) {
		t.Parallel()
		workers := &scriptedWorkers{errs: []error{workergrpc.ErrWorkerTaskRequeued}, status: "success"}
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

	t.Run("a successful task returns its output and handle", func(t *testing.T) {
		t.Parallel()
		workers := &scriptedWorkers{status: "success", output: json.RawMessage(`{"ok":true}`)}

		result, err := Call(context.Background(), workerTargetFor(workers), []byte(`{"in":1}`), testOptions())

		require.NoError(t, err)
		assert.True(t, result.Answered)
		assert.Equal(t, "task-handle", result.WorkerTask)
		assert.JSONEq(t, `{"ok":true}`, string(result.Output))
		assert.Equal(t, []string{`{"in":1}`}, workers.payloads)
	})

	t.Run("a failed task is a rejection that keeps the worker's message and handle", func(t *testing.T) {
		t.Parallel()
		workers := &scriptedWorkers{status: "failed", reason: "card declined"}

		result, err := Call(context.Background(), workerTargetFor(workers), nil, testOptions())

		rejected := requireRejected(t, err)
		assert.Zero(t, rejected.Status)
		assert.Equal(t, "card declined", rejected.Error())
		assert.True(t, rejected.Retryable())
		assert.True(t, result.Answered)
		assert.Equal(t, "task-handle", result.WorkerTask)
	})
}
