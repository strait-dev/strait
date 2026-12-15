package worker

import (
	"context"
	"errors"
	"time"

	"github.com/getsentry/sentry-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"

	"strait/internal/deadletter"
	"strait/internal/domain"
)

func (e *Executor) handleFailure(ctx context.Context, run *domain.JobRun, job *domain.Job, policy executionPolicy, err error, execTrace *domain.ExecutionTrace) bool {
	ctx, span := otel.Tracer("strait").Start(ctx, "executor.HandleFailure")
	defer span.End()
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}

	errMsg := err.Error()
	reason := runFailureReason(err)
	addWorkerRunBreadcrumb(ctx, "worker.dispatch", "run failed", run, job, map[string]any{
		fieldFailureReason: string(reason),
		fieldMaxAttempts:   policy.maxAttempts,
	})
	declared, _ := errors.AsType[*domain.DeclaredError](err)
	if isExpectedEnd(declared) {
		// The target did its work and said how it ended, so the answer counts for its health and
		// closes its circuit.
		e.recordSuccessfulDispatchSignals(ctx, job, successfulRunTransition{execDur: runningTime(run, time.Now())})
	} else {
		e.recordFailedDispatchSignals(ctx, job, failedDispatchSignalFailure)
	}

	e.logger.WarnContext(ctx,
		"run failed",
		"run_id", run.ID,
		"job_id", run.JobID,
		"attempt", run.Attempt,
		"max_attempts", policy.maxAttempts,
		"error", errMsg,
		"failure_reason", reason,
	)

	now := time.Now()
	transition := newFailureRunTransition(run, job, policy, err, errMsg, reason, now)
	if transition.poisonPill != nil {
		e.logger.Warn("poison pill detected: consecutive same-error failures",
			"run_id", run.ID, "error_hash", transition.poisonPill.hash, "count", transition.poisonPill.count,
			"threshold", transition.poisonPill.threshold)
	}

	if transition.retry {
		addWorkerRunBreadcrumb(ctx, "worker.retry", "run retry scheduled", run, job, map[string]any{
			fieldAttempt:       run.Attempt + 1,
			fieldNextRetryAt:   transition.retryAt.Format(time.RFC3339),
			fieldFailureReason: string(reason),
		})
		return e.requeueRunForRetry(ctx, run, job, transition.retryAt, transition.fields, execTrace, retryRequeueLogMessages{
			updateFailure: "failed to re-enqueue run",
			success:       "run re-enqueued for retry",
		})
	}

	return e.endFailedRun(ctx, run, job, policy, transition, now, execTrace)
}

// endFailedRun ends a failed run with no attempt left and reports whether it was written.
func (e *Executor) endFailedRun(
	ctx context.Context, run *domain.JobRun, job *domain.Job, policy executionPolicy,
	transition failureRunTransition, now time.Time, execTrace *domain.ExecutionTrace,
) bool {
	errMsg, reason := transition.errMsg, transition.reason
	fields := transition.fields
	run.FinishedAt = &now
	targetStatus, eventType := domain.RunStateFailed, EventFailed
	if !transition.expected {
		targetStatus, eventType = e.deadLetterTarget(ctx, run, fields), EventDeadLettered
	}
	if !transition.expected && targetStatus != domain.RunStateDeadLetter {
		eventType = EventSystemFailed
	}
	e.addExecutionTraceField(fields, targetStatus, execTrace)
	run.Status = targetStatus
	run.FailureReason = reason

	if !transition.expected {
		e.captureExhaustedFailure(run, errMsg, policy.maxAttempts)
	}

	updateErr := e.completeRunWithWebhook(ctx, run, job, targetStatus, fields)
	if updateErr != nil {
		e.logger.ErrorContext(ctx,
			"failed to mark run terminal",
			"run_id", run.ID,
			"job_id", run.JobID,
			"error", updateErr,
		)
		e.recordLateResult(ctx, run, updateErr, lateResult{Status: string(domain.RunStateFailed), Error: errMsg})
		return false
	}
	applyTerminalRunFields(run, targetStatus, fields)
	e.recordTerminalRunCost(ctx, job, run)
	e.emit(ctx, newTerminalRunEvent(eventType, run, job, targetStatus, execTrace))
	e.notifyStepEnd(ctx, run, fields)

	return true
}

// runningTime is how long the attempt of the run has run at now, a time of this process.
func runningTime(run *domain.JobRun, now time.Time) time.Duration {
	if run.StartedAt == nil {
		return 0
	}
	return max(run.DatabaseTime(now).Sub(*run.StartedAt), 0)
}

// captureExhaustedFailure reports a failed run with no attempt left, which already
// carries its final status and failure reason.
func (e *Executor) captureExhaustedFailure(run *domain.JobRun, errMsg string, maxAttempts int) {
	sentry.WithScope(func(scope *sentry.Scope) {
		e.applyWorkerSentryScope(scope, run, map[string]any{fieldFailureReason: string(run.FailureReason)})
		scope.SetLevel(sentry.LevelWarning)
		scope.SetContext("failure", map[string]any{
			"error_message":    errMsg,
			fieldFailureReason: string(run.FailureReason),
			fieldMaxAttempts:   maxAttempts,
			"final_status":     string(run.Status),
		})
		if run.Status == domain.RunStateDeadLetter {
			scope.SetFingerprint([]string{"run_dead_lettered", run.JobID})
			sentry.CaptureMessage("run dead-lettered: " + errMsg)
		} else {
			scope.SetFingerprint([]string{"run_dlq_overflow", run.JobID})
			sentry.CaptureMessage("run failed before dead-lettering: " + errMsg)
		}
	})
}

// deadLetterTarget returns the state of a run that has no attempt left, and states
// in fields why when the dead-letter cap ends it failed instead.
func (e *Executor) deadLetterTarget(ctx context.Context, run *domain.JobRun, fields map[string]any) domain.RunStateName {
	// A move that trims the queue makes its own room.
	if e.deadLetterTrim() != (domain.DLQLimits{}) {
		return domain.RunStateDeadLetter
	}
	runError, _ := fields[fieldError].(string)
	state, runError := e.deadLetterCap.Target(ctx,
		deadletter.Run{ProjectID: run.ProjectID, JobID: run.JobID, RunID: run.ID}, runError)
	if state != domain.RunStateDeadLetter {
		fields[fieldError] = runError
	}
	return state
}

// deadLetterTrim returns the limits the executor's moves into dead_letter carry. Without a
// database pool no move can carry them and deadLetterTarget makes the room before the move.
func (e *Executor) deadLetterTrim() domain.DLQLimits {
	if e.completions == nil {
		return domain.DLQLimits{}
	}
	return e.deadLetterCap.TrimOnEntry()
}
