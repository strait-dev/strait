package worker

import (
	"context"
	"fmt"

	"strait/internal/domain"
	"strait/internal/store"
)

// checkNotCanceled reads, right before an HTTP call, whether the run was canceled after it was
// claimed. It costs one primary key read per call: the heartbeat finds a cancel only on its next
// beat. It returns domain.ErrRunCanceled for a canceled run, which the caller leaves as it is.
// Worker mode needs no read of its own, because recording the assignment refuses a canceled run.
func (e *Executor) checkNotCanceled(ctx context.Context, run *domain.JobRun) error {
	canceled, err := e.store.ListCanceledRunIDs(ctx, store.NewSystemScope("worker-dispatch"), []string{run.ID})
	if err != nil {
		return fmt.Errorf("check whether run %s was canceled: %w", run.ID, err)
	}
	if len(canceled) > 0 {
		return domain.ErrRunCanceled
	}
	return nil
}
