package dispatch

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/workers"
)

// Workers is the worker plane as dispatch uses it. workers.WorkerDispatcher sends to
// the streams of its own process, workers.Sender to those of gateways, and
// workers.LocalFirst to both.
type Workers interface {
	// WorkerDispatch sends the run to a connected worker and waits for its
	// result. The idempotency key travels on ctx.
	WorkerDispatch(ctx context.Context, run *domain.JobRun, job *domain.Job) (*workertask.Result, error)
}

var (
	_ Workers = (*workers.WorkerDispatcher)(nil)
	_ Workers = (*workers.Sender)(nil)
	_ Workers = (*workers.LocalFirst)(nil)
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

	task, err := t.Workers.WorkerDispatch(workers.WithIdempotencyKey(ctx, opts.Key), &run, t.Job)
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
	case errors.Is(err, workers.ErrNoWorkerForJob):
		return fmt.Errorf("%w: %w", ErrNoWorkerForJob, err)
	case errors.Is(err, workers.ErrCallNotSent):
		return fmt.Errorf("%w: %w", ErrCallNotSent, err)
	case errors.Is(err, workers.ErrNoWorkerAvailable):
		return fmt.Errorf("%w: %w", ErrNoWorkerAvailable, err)
	case errors.Is(err, workers.ErrWorkerTaskRequeued):
		return fmt.Errorf("%w: %w", ErrCallRequeued, err)
	case errors.Is(err, workers.ErrWorkerLost):
		return fmt.Errorf("%w: %w", ErrWorkerLost, err)
	case errors.Is(err, workers.ErrWorkerGone):
		return fmt.Errorf("%w: %w", ErrTargetUnreachable, err)
	default:
		return err
	}
}
