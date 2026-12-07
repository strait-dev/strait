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

// RunAdmission is the per-run limit seam. The executor calls AdmitRun after it
// has resolved the job and before it starts the run. A nil RunAdmission admits
// every run.
//
// AdmitRun returns a release function that the executor calls when the run
// leaves the executor, whether it succeeded or failed; release may be nil when
// the check holds nothing. A non-nil error stops the call: ErrRunHeld and
// ErrRunRefused say what happens to the run, and any other error fails it as a
// system failure with the error text as the reason.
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
		e.logger.Warn("run rejected by limit", "run_id", run.ID, "project_id", job.ProjectID, "error", err)
		e.handleSystemFailureWithJob(ctx, run, job, err.Error())
	}
	return nil, false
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
