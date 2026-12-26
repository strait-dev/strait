package worker

import (
	"context"
	"time"

	"strait/internal/domain"
)

// requeueWorkerModeRun puts a run whose call was not sent back in the queue on the same attempt. Like
// waitUnsent it tries again while the database does not answer. A wait above zero keeps it from being claimed
// that long, from the try that is written; the release of due runs sends it again.
func (e *Executor) requeueWorkerModeRun(ctx context.Context, run *domain.JobRun, reason string, wait time.Duration) {
	from := run.Status
	if from == "" {
		from = domain.RunStateRunning
	}
	requeueCtx := ctx
	var cancel context.CancelFunc
	if ctx.Err() != nil {
		requeueCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
	}
	if err := e.moveUnsent(requeueCtx, func(ctx context.Context) error {
		fields := queuedRunResetFields()
		if wait > 0 {
			retryAt := time.Now().Add(wait)
			fields[fieldNextRetryAt] = &retryAt
		}
		return e.store.UpdateRunStatus(ctx, run.ID, from, domain.RunStateQueued, fields)
	}); err != nil {
		e.logger.Warn("executeWorkerMode: requeue failed",
			"run_id", run.ID,
			"from", from,
			"reason", reason,
			"error", err,
		)
		return
	}
	run.Status = domain.RunStateQueued
	if wait <= 0 {
		e.enqueueExistingRunIfReady(requeueCtx, run, reason)
	}
}

func queuedRunResetFields() map[string]any {
	return map[string]any{
		fieldError:       nil,
		fieldFinishedAt:  nil,
		"heartbeat_at":   nil,
		fieldNextRetryAt: nil,
		fieldStartedAt:   nil,
	}
}

func (e *Executor) enqueueExistingRunIfReady(ctx context.Context, run *domain.JobRun, reason string) {
	if e == nil || e.queue == nil || run == nil {
		return
	}
	enqueuer, ok := e.queue.(existingRunEnqueuer)
	if !ok {
		return
	}
	readyRun := *run
	readyRun.Status = domain.RunStateQueued
	if err := enqueuer.EnqueueExisting(ctx, &readyRun); err != nil {
		e.logger.Warn("failed to emit ready event for requeued run",
			"run_id", run.ID,
			"reason", reason,
			"error", err,
		)
	}
}
