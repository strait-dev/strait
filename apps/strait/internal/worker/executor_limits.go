package worker

import (
	"context"
	"errors"
	"time"

	"strait/internal/domain"
)

var (
	// ErrRunHeld means admission paused the run for a person. The executor stops without
	// touching it.
	ErrRunHeld = errors.New("run held")
	// ErrRunRefused means the run may not be called, now or on a retry. The executor ends
	// it as non-retryable.
	ErrRunRefused = errors.New("run refused")
)

const (
	// admissionRetryDelay is how long a run whose admission could not be decided waits
	// before it is claimed again.
	admissionRetryDelay = 5 * time.Second
	// admissionRequeueTimeout bounds the requeue write, which outlives a canceled claim.
	admissionRequeueTimeout = 5 * time.Second
	admissionDeferredReason = "run limits could not be checked; the run is queued again"
)

// RunAdmission is the per-run limit seam. The executor calls AdmitRun after it
// has resolved the job and before it starts the run. A nil RunAdmission admits
// every run.
//
// AdmitRun returns a release function that the executor calls when the run
// leaves the executor, whether it succeeded or failed; release may be nil when
// the check holds nothing. A non-nil error stops the call: ErrRunHeld and
// ErrRunRefused say what happens to the run, and any other error means the check
// could not decide, so the run is queued again after a short delay.
type RunAdmission interface {
	AdmitRun(ctx context.Context, job *domain.Job, run *domain.JobRun) (release func(), err error)
}

// admitRun applies the configured RunAdmission. It reports false when the run
// must not be called.
func (e *Executor) admitRun(ctx context.Context, run *domain.JobRun, job *domain.Job) (func(), bool) {
	if e.runAdmission == nil {
		return nil, true
	}
	release, err := e.runAdmission.AdmitRun(ctx, job, run)
	switch {
	case err == nil:
		return release, true
	case errors.Is(err, ErrRunHeld):
		e.logger.Info("run held by limit", "run_id", run.ID, "project_id", job.ProjectID, "error", err)
	case errors.Is(err, ErrRunRefused):
		e.logger.Warn("run refused by limit", "run_id", run.ID, "project_id", job.ProjectID, "error", err)
		e.refuseRun(ctx, run, job, err.Error())
	default:
		e.logger.Warn("run admission could not be checked", "run_id", run.ID, "project_id", job.ProjectID, "error", err)
		e.deferRun(ctx, run)
	}
	return nil, false
}

// deferRun queues a claimed run that was not called for a later claim. It spends no attempt
// and is not counted as a snooze, because an unreadable limit says nothing about the run: it
// waits for the check to work or for its own expiry. When the write fails too, the run stays
// claimed until stale run recovery takes it back.
func (e *Executor) deferRun(ctx context.Context, run *domain.JobRun) {
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), admissionRequeueTimeout)
	defer cancel()

	retryAt := time.Now().Add(admissionRetryDelay)
	if err := e.store.SnoozeRunWithLock(writeCtx, run.ID, domain.RunStateRunning, domain.RunStateQueued, map[string]any{
		"error":         admissionDeferredReason,
		"started_at":    nil,
		"finished_at":   nil,
		"next_retry_at": &retryAt,
	}); err != nil {
		e.logger.Error("failed to requeue a run whose admission could not be checked",
			"run_id", run.ID, "job_id", run.JobID, "error", err)
		return
	}
	e.emit(ctx, RunLifecycleEvent{
		Type: EventSnoozed, Run: run,
		FromStatus: domain.RunStateRunning, ToStatus: domain.RunStateQueued,
		Attempt: run.Attempt,
	})
}

// refuseRun ends a run that no retry could call.
func (e *Executor) refuseRun(ctx context.Context, run *domain.JobRun, job *domain.Job, reason string) {
	transition := newSystemFailureTransition(run, reason, time.Now())
	transition.fields = terminalStatusFields(transition.finished, reason, domain.FailureReasonNonRetryable)
	transition.to = e.deadLetterTarget(ctx, run, transition.fields)
	if err := e.store.UpdateRunStatus(ctx, run.ID, transition.from, transition.to, transition.fields); err != nil {
		e.logger.Error("failed to end refused run", "run_id", run.ID, "job_id", run.JobID, "error", err)
		return
	}
	run.Status = transition.to
	run.FinishedAt = &transition.finished
	run.FailureReason = domain.FailureReasonNonRetryable
	e.emit(ctx, newSystemFailedRunEvent(run, transition))
	e.notifyWorkflowCallback(ctx, run)
	if e.onCompleteTrigger != nil {
		e.onCompleteTrigger.MaybeTriggerOnFailure(ctx, run, job, reason)
	}
}
