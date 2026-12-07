package worker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"strait/internal/domain"

	"github.com/getsentry/sentry-go"
	"go.opentelemetry.io/otel"
)

func (e *Executor) handleFailure(ctx context.Context, run *domain.JobRun, job *domain.Job, policy executionPolicy, err error, execTrace *domain.ExecutionTrace) bool {
	ctx, span := otel.Tracer("strait").Start(ctx, "executor.HandleFailure")
	defer span.End()

	errMsg := err.Error()
	reason := runFailureReason(err)
	addWorkerRunBreadcrumb(ctx, "worker.dispatch", "run failed", run, job, map[string]any{
		"failure_reason": string(reason),
		"max_attempts":   policy.maxAttempts,
	})
	e.recordFailedDispatchSignals(ctx, job, failedDispatchSignalFailure)

	e.logger.Warn(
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
			"attempt":        run.Attempt + 1,
			"next_retry_at":  transition.retryAt.Format(time.RFC3339),
			"failure_reason": string(reason),
		})
		return e.requeueRunForRetry(ctx, run, job, transition.retryAt, transition.fields, execTrace, retryRequeueLogMessages{
			updateFailure: "failed to re-enqueue run",
			success:       "run re-enqueued for retry",
		})
	}

	errMsg = transition.errMsg
	fields := transition.fields
	run.FinishedAt = &now
	targetStatus := e.deadLetterTarget(ctx, run, fields)
	eventType := EventDeadLettered
	if targetStatus != domain.RunStateDeadLetter {
		eventType = EventSystemFailed
	}
	e.addExecutionTraceField(fields, targetStatus, execTrace)
	run.Status = targetStatus
	run.FailureReason = reason

	sentry.WithScope(func(scope *sentry.Scope) {
		e.applyWorkerSentryScope(scope, run, map[string]any{"failure_reason": string(reason)})
		scope.SetLevel(sentry.LevelWarning)
		scope.SetContext("failure", map[string]any{
			"error_message":  errMsg,
			"failure_reason": string(reason),
			"max_attempts":   policy.maxAttempts,
			"final_status":   string(targetStatus),
		})
		if targetStatus == domain.RunStateDeadLetter {
			scope.SetFingerprint([]string{"run_dead_lettered", run.JobID})
			sentry.CaptureMessage(fmt.Sprintf("run dead-lettered: %s", errMsg))
		} else {
			scope.SetFingerprint([]string{"run_dlq_overflow", run.JobID})
			sentry.CaptureMessage(fmt.Sprintf("run failed before dead-lettering: %s", errMsg))
		}
	})

	updateErr := e.completeRunWithWebhook(ctx, run, job, targetStatus, fields)
	if updateErr != nil {
		e.logger.Error(
			"failed to mark run terminal",
			"run_id", run.ID,
			"job_id", run.JobID,
			"error", updateErr,
		)
		e.recordLateResult(ctx, run, updateErr, lateResult{Status: string(domain.RunStateFailed), Error: errMsg})
		return false
	}
	e.recordTerminalRunCost(ctx, job, run)
	e.emit(ctx, newTerminalRunEvent(eventType, run, job, targetStatus, execTrace))
	e.notifyWorkflowCallback(ctx, run)

	// Trigger on_failure job/workflow if configured.
	if e.onCompleteTrigger != nil {
		e.onCompleteTrigger.MaybeTriggerOnFailure(ctx, run, job, errMsg)
	}
	return true
}

// deadLetterTarget returns the state of a run that has no attempt left. The
// dead-letter cap decides it: under the reject policy a full dead-letter queue
// ends the run failed instead, with the same failure reason and the overflow
// stated in its error. A cap check that fails lets the run be dead-lettered.
func (e *Executor) deadLetterTarget(ctx context.Context, run *domain.JobRun, fields map[string]any) domain.RunStateName {
	if e.dlqCapEnforcer == nil {
		return domain.RunStateDeadLetter
	}
	_, err := e.dlqCapEnforcer.EnforceBeforeTransition(ctx, run.ProjectID, run.JobID)
	switch {
	case err == nil:
		return domain.RunStateDeadLetter
	case errors.Is(err, ErrDLQOverflow):
		fields["error"] = fmt.Sprintf("dlq overflow: cap reached before dead-lettering run: %v", fields["error"])
		return domain.RunStateFailed
	default:
		e.logger.Warn("dlq cap check failed; allowing dead-letter transition",
			"run_id", run.ID,
			"job_id", run.JobID,
			"project_id", run.ProjectID,
			"error", err,
		)
		return domain.RunStateDeadLetter
	}
}
