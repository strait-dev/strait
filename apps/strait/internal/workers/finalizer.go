package workers

import (
	"context"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
)

// WorkerRunResultFinalizer owns the authoritative run-state transition for
// worker-mode results received outside the normal WorkerDispatch wait path.
type WorkerRunResultFinalizer interface {
	// FinalizeWorkerRunResult applies result, the answer to task, while the claim the task was given
	// for still holds the run. An answer that came too late is settled without moving the run. It
	// returns the status that closes the task, or an error when the answer has to be tried again.
	FinalizeWorkerRunResult(ctx context.Context, task domain.WorkerTask, result workertask.Result) (domain.WorkerTaskStatus, error)
}
