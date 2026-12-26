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

// WorkflowWorkers is the worker plane as the workflow engine uses it: it sends one call of a workflow run to a
// connected worker that serves the workflow in the code version of the run, and returns its answer.
type WorkflowWorkers interface {
	WorkflowDispatch(ctx context.Context, call *workertask.WorkflowCall) (*workertask.Result, error)
}

// CallWorkflowWorker sends call through w. The errors are those of WorkerTarget.Send: ErrNoWorkerAvailable
// and ErrNoWorkerForJob (no worker serves it now) and ErrCallNotSent cost nothing, ErrWorkerLost and
// ErrCallRequeued say a worker may have made the call. A task the worker answered comes back without an
// error, whatever its status: its output holds the outcome of the call.
func CallWorkflowWorker(ctx context.Context, w WorkflowWorkers, call *workertask.WorkflowCall) (*workertask.Result, error) {
	task, err := w.WorkflowDispatch(ctx, call)
	if err != nil {
		return nil, workerError(err)
	}
	if task == nil {
		task = &workertask.Result{}
	}
	return task, nil
}

var (
	_ WorkflowWorkers = (*workers.WorkerDispatcher)(nil)
	_ WorkflowWorkers = (*workers.Sender)(nil)
	_ WorkflowWorkers = (*workers.LocalFirst)(nil)
	_ Workers         = (*workers.WorkerDispatcher)(nil)
	_ Workers         = (*workers.Sender)(nil)
	_ Workers         = (*workers.LocalFirst)(nil)
	_ Target          = (*WorkerTarget)(nil)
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
	run.Payload, run.PayloadRef = payload, opts.PayloadRef
	run.Attempt = opts.Attempt

	ctx = workers.WithResume(workers.WithCall(ctx, opts.Key, opts.Deadline), opts.Resume)
	task, err := t.Workers.WorkerDispatch(ctx, &run, t.Job)
	if err != nil {
		return Result{}, workerError(err)
	}
	if task == nil {
		// An answer with nothing in it is a failed task, not a missing worker.
		task = &workertask.Result{}
	}

	result := Result{WorkerTask: task}
	if !task.Succeeded() {
		return result, TaskFailure(*task)
	}
	ref, err := task.OutputRef()
	if err != nil {
		return result, fmt.Errorf("%w: %w", ErrBadReference, err)
	}
	if ref != nil {
		result.OutputRef = ref
		return result, nil
	}
	result.Output = task.Output
	return result, nil
}

// TaskFailure is the error of a task that did not succeed.
func TaskFailure(task workertask.Result) *TargetRejectedError {
	rejected := &TargetRejectedError{Message: task.FailureMessage(), Declared: task.DeclaredError()}
	if rejected.Declared != nil {
		rejected.RetryAfter = rejected.Declared.RetryAfter()
	}
	return rejected
}

func workerError(err error) error {
	switch {
	case errors.Is(err, workers.ErrNoWorkerForJob):
		return fmt.Errorf("%w: %w", ErrNoWorkerForJob, err)
	case errors.Is(err, workers.ErrCallNotSent):
		return fmt.Errorf("%w: %w", ErrCallNotSent, err)
	case errors.Is(err, workers.ErrNoWorkerForQueue):
		return fmt.Errorf("%w: %w", ErrNoWorkerAvailable, err)
	case errors.Is(err, workers.ErrWorkerTaskRequeued):
		return fmt.Errorf("%w: %w", ErrCallRequeued, err)
	case errors.Is(err, workers.ErrWorkerLost):
		return fmt.Errorf("%w: %w", ErrWorkerLost, err)
	default:
		return err
	}
}
