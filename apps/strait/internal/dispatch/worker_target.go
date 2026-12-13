package dispatch

import (
	"context"
	"errors"
	"fmt"

	workergrpc "strait/internal/api/grpc"
	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
)

// Workers is the worker plane as dispatch uses it. grpc.WorkerDispatcher
// satisfies it.
type Workers interface {
	// WorkerDispatch sends the run to a connected worker and waits for its
	// result. The idempotency key travels on ctx.
	WorkerDispatch(ctx context.Context, run *domain.JobRun, job *domain.Job) (*workertask.Result, error)
}

var (
	_ Workers = (*workergrpc.WorkerDispatcher)(nil)
	_ Target  = (*WorkerTarget)(nil)
)

// WorkerTarget calls customer code on a connected worker.
type WorkerTarget struct {
	Workers Workers
	Run     *domain.JobRun
	Job     *domain.Job
}

// Send assigns the run to a worker with payload as its input. A result the
// worker reports as anything but success is a TargetRejectedError next to
// Result.WorkerTask.
func (t *WorkerTarget) Send(ctx context.Context, payload []byte, opts Options) (Result, error) {
	run := *t.Run
	run.Payload = payload
	run.Attempt = opts.Attempt

	task, err := t.Workers.WorkerDispatch(workergrpc.WithIdempotencyKey(ctx, opts.Key), &run, t.Job)
	if err != nil {
		return Result{}, workerError(err)
	}
	if task == nil {
		// An answer with nothing in it is a failed task, not a missing worker.
		task = &workertask.Result{}
	}

	result := Result{WorkerTask: task}
	if !task.Succeeded() {
		return result, &TargetRejectedError{Message: task.FailureMessage()}
	}
	result.Output = task.Output
	return result, nil
}

func workerError(err error) error {
	switch {
	case errors.Is(err, workergrpc.ErrNoWorkerAvailable):
		return fmt.Errorf("%w: %w", ErrNoWorkerAvailable, err)
	case errors.Is(err, workergrpc.ErrWorkerTaskRequeued):
		return fmt.Errorf("%w: %w", ErrTargetUnreachable, err)
	default:
		return err
	}
}
