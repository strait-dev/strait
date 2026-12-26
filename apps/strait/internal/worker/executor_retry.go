package worker

import (
	"context"
	"time"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/queue"
)

// recordRetryAttempt samples the attempt number each time a run is
// re-enqueued for retry. No-op if queue metrics were never initialised.
func recordRetryAttempt(ctx context.Context, attempt int) {
	qm, err := queue.Metrics()
	if err != nil {
		return
	}
	if qm == nil || qm.RetryAttempts == nil {
		return
	}
	qm.RetryAttempts.Record(ctx, float64(attempt))
}

type retryRequeueLogMessages struct {
	updateFailure string
	success       string
}

func (e *Executor) requeueRunForRetry(
	ctx context.Context,
	run *domain.JobRun,
	job *domain.Job,
	retryAt time.Time,
	fields map[string]any,
	execTrace *domain.ExecutionTrace,
	logs retryRequeueLogMessages,
) bool {
	crashpoint.Hit(crashpoint.WorkerBeforeRetrySchedule)
	// One write requeues the run and sets its retry time, so a crash cannot
	// leave one without the other.
	fields[fieldNextRetryAt] = retryAt
	if err := e.retryRunWrite(ctx, run, func(ctx context.Context) error {
		return e.store.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateQueued, fields)
	}); err != nil {
		e.logger.Error(
			logs.updateFailure,
			"run_id", run.ID,
			"job_id", run.JobID,
			"error", err,
		)
		errMsg, _ := fields[fieldError].(string)
		e.recordLateResult(ctx, run, err, lateResult{Status: string(domain.RunStateFailed), Error: errMsg})
		return false
	}
	crashpoint.Hit(crashpoint.WorkerAfterRetrySchedule)
	if logs.success != "" {
		e.logger.Info(
			logs.success,
			"run_id", run.ID,
			"job_id", run.JobID,
			"attempt", run.Attempt+1,
			"next_retry_at", retryAt,
		)
	}
	recordRetryAttempt(ctx, run.Attempt+1)
	e.emit(ctx, newRetriedRunEvent(run, job, execTrace))
	return true
}
