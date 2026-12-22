package worker

import (
	"context"
	"errors"
	"strconv"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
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
	// before it is claimed again. Each further failure in a row doubles the wait, up to
	// admissionMaxRetryDelay, so an outage is not met with a steady stream of claims.
	admissionRetryDelay    = 5 * time.Second
	admissionMaxRetryDelay = 5 * time.Minute
	// The run metadata that counts those failures. The generation is the claim of the
	// last one: only the claim right after it continues the row, so a successful check
	// needs no write to reset the count.
	admissionFailuresKey         = "admission_failures"
	admissionFailedGenerationKey = "admission_failed_generation"
	// admissionRequeueTimeout bounds the requeue write, which outlives a canceled claim.
	admissionRequeueTimeout = 5 * time.Second
	admissionDeferredReason = "run limits could not be checked; the run is queued again"
	// lookupDeferredReason is for a read of the job, its policy or its circuit that failed.
	lookupDeferredReason = "the run could not be prepared; it is queued again"
)

// RunAdmission is the per-run limit seam. The executor calls AdmitRun after it
// has resolved the job and before it starts the run, and for each claim of a
// workflow run before its call, with a nil job. A nil RunAdmission admits
// every run.
//
// AdmitRun returns a release function that the executor calls when the run
// leaves the executor, whether it succeeded or failed; release may be nil when
// the check holds nothing. A non-nil error stops the call: ErrRunHeld and
// ErrRunRefused say what happens to the run, and any other error means the check
// could not decide, so the run is queued again after a delay that grows while
// the check keeps failing.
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
		e.refuseRun(ctx, run, err.Error())
	default:
		e.logger.Warn("run admission could not be checked", "run_id", run.ID, "project_id", job.ProjectID, "error", err)
		e.deferRun(ctx, run, admissionDeferredReason)
	}
	return nil, false
}

// deferRun queues a claimed run that was not called for a later claim. It spends no attempt
// and is not counted as a snooze, because a read that failed says nothing about the run: it
// waits for the read to work or for its own expiry. The caller logs the error; reason is stored. When the write fails too, the run stays
// claimed until stale run recovery takes it back.
func (e *Executor) deferRun(ctx context.Context, run *domain.JobRun, reason string) {
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), admissionRequeueTimeout)
	defer cancel()

	failures := admissionFailures(run) + 1
	retryAt := time.Now().Add(admissionBackoff(failures))
	if err := e.moveUnsent(writeCtx, func(ctx context.Context) error {
		return e.store.SnoozeRunWithLock(ctx, run.ID, domain.RunStateRunning, domain.RunStateQueued, map[string]any{
			fieldError:       reason,
			fieldStartedAt:   nil,
			fieldFinishedAt:  nil,
			fieldNextRetryAt: &retryAt,
			"metadata": map[string]string{
				admissionFailuresKey:         strconv.Itoa(failures),
				admissionFailedGenerationKey: strconv.FormatInt(run.ClaimGeneration, 10),
			},
		})
	}); err != nil {
		e.logger.Error("failed to requeue a run that was not called",
			"run_id", run.ID, "job_id", run.JobID, "error", err)
		return
	}
	e.emit(ctx, RunLifecycleEvent{
		Type: EventSnoozed, Run: run,
		FromStatus: domain.RunStateRunning, ToStatus: domain.RunStateQueued,
		Attempt: run.Attempt,
	})
}

// admissionFailures is how many claims in a row, ending with the one before this, could
// not decide the run. Metadata can be written by the run itself, so a value that cannot be
// read or is out of range only changes how long the run waits, within the bounds.
func admissionFailures(run *domain.JobRun) int {
	generation, err := strconv.ParseInt(run.Metadata[admissionFailedGenerationKey], 10, 64)
	// Queueing a run again raises its claim generation by one.
	if err != nil || generation != run.ClaimGeneration-1 {
		return 0
	}
	failures, err := strconv.Atoi(run.Metadata[admissionFailuresKey])
	if err != nil {
		return 0
	}
	// 64 doublings are past the cap many times over.
	const maxDoublings = 64
	return min(max(failures, 0), maxDoublings)
}

// admissionBackoff is the wait after the given number of failed checks in a row.
func admissionBackoff(failures int) time.Duration {
	delay := admissionRetryDelay
	for i := 1; i < failures && delay < admissionMaxRetryDelay; i++ {
		delay *= 2
	}
	return min(delay, admissionMaxRetryDelay)
}

// failLookup handles a read before the call that failed. Nothing was sent, so the run is queued again
// (RUNS-141), except when the read found that what the run needs is gone: then it ends with gone.
func (e *Executor) failLookup(ctx context.Context, run *domain.JobRun, err error, gone string) {
	if errors.Is(err, store.ErrJobNotFound) || errors.Is(err, store.ErrPipelineRunNotFound) || errors.Is(err, store.ErrMissingScope) {
		e.handleSystemFailure(ctx, run, gone)
		return
	}
	e.deferRun(ctx, run, lookupDeferredReason)
}

// refuseRun ends a run that no retry could call.
func (e *Executor) refuseRun(ctx context.Context, run *domain.JobRun, reason string) {
	transition := newSystemFailureTransition(run, reason, time.Now())
	transition.fields = terminalStatusFields(transition.finished, reason, domain.FailureReasonNonRetryable)
	transition.to = e.deadLetterTarget(ctx, run, &transition.fields)
	if err := e.endRun(ctx, run, transition); err != nil {
		e.logger.Error("failed to end refused run", "run_id", run.ID, "job_id", run.JobID, "error", err)
		return
	}
	applyTerminalRunFields(run, transition.to, &transition.fields)
	e.emit(ctx, newSystemFailedRunEvent(run, transition))
	e.notifyStepEnd(ctx, run, &transition.fields)
}
