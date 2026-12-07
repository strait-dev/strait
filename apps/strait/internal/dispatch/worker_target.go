package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	workergrpc "strait/internal/api/grpc"
	"strait/internal/domain"
)

const workerResultStatusSuccess = "success"

// Workers is the worker plane as dispatch uses it. grpc.WorkerDispatcher
// satisfies it.
type Workers interface {
	// WorkerDispatch sends the run to a connected worker and waits for its
	// result. The idempotency key travels on ctx.
	WorkerDispatch(ctx context.Context, run *domain.JobRun, job *domain.Job) (any, error)
	ResultStatus(result any) string
	ResultError(result any) string
	ResultOutput(result any) json.RawMessage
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
// Result.Answered.
func (t *WorkerTarget) Send(ctx context.Context, payload []byte, opts Options) (Result, error) {
	run := *t.Run
	run.Payload = payload
	run.Attempt = opts.Attempt

	answer, err := t.Workers.WorkerDispatch(workergrpc.WithIdempotencyKey(ctx, opts.Key), &run, t.Job)
	if err != nil {
		return Result{}, workerError(err)
	}

	result := Result{Answered: true, WorkerTask: answer}
	if status := t.Workers.ResultStatus(answer); status != workerResultStatusSuccess {
		return result, &TargetRejectedError{Message: workerFailureMessage(status, t.Workers.ResultError(answer))}
	}
	result.Output = t.Workers.ResultOutput(answer)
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

func workerFailureMessage(status, message string) string {
	switch {
	case message != "":
		return message
	case status == "":
		return "worker returned malformed or empty result"
	default:
		return fmt.Sprintf("worker reported terminal status %q without error message", status)
	}
}
