package worker

import (
	"context"
	"time"

	"github.com/getsentry/sentry-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
)

const executionTimedOutError = "execution timed out"

func (e *Executor) handleTimeout(ctx context.Context, run *domain.JobRun, job *domain.Job, policy executionPolicy, execTrace *domain.ExecutionTrace) {
	ctx, span := otel.Tracer("strait").Start(ctx, "executor.HandleTimeout")
	defer span.End()
	span.SetStatus(codes.Error, executionTimedOutError)
	if run.PastDeadline(time.Now()) {
		e.recordFailedDispatchSignals(ctx, job, failedDispatchSignalTimeout)
		e.handleRunTimeout(ctx, run, job, execTrace)
		return
	}
	addWorkerRunBreadcrumb(ctx, "worker.dispatch", "run timed out", run, job, map[string]any{
		"timeout_secs":   policy.timeoutSecs,
		fieldMaxAttempts: policy.maxAttempts,
	})
	e.recordFailedDispatchSignals(ctx, job, failedDispatchSignalTimeout)

	e.logger.WarnContext(ctx,
		"run timed out",
		"run_id", run.ID,
		"job_id", run.JobID,
		"attempt", run.Attempt,
		"timeout_secs", policy.timeoutSecs,
	)

	now := time.Now()
	transition := newTimeoutRunTransition(run, job, policy, now)
	if transition.retry {
		e.requeueRunForRetry(ctx, run, job, transition.retryAt, transition.fields, execTrace, retryRequeueLogMessages{
			updateFailure: "failed to re-enqueue timed out run",
		})
		return
	}
	e.finishTimedOutRun(ctx, span, run, job, policy, transition, execTrace, now)
}

func (e *Executor) finishTimedOutRun(
	ctx context.Context,
	span trace.Span,
	run *domain.JobRun,
	job *domain.Job,
	policy executionPolicy,
	transition timeoutRunTransition,
	execTrace *domain.ExecutionTrace,
	now time.Time,
) {
	fields := transition.fields
	run.FinishedAt = &now
	targetStatus := e.deadLetterTarget(ctx, run, fields)
	run.Status = targetStatus
	run.FailureReason = domain.FailureReasonJobError
	e.addExecutionTraceField(fields, targetStatus, execTrace)

	e.captureExhaustedTimeout(run, policy)

	err := e.completeRunWithWebhook(ctx, run, job, targetStatus, fields)
	if err != nil {
		span.RecordError(err)
		e.logger.ErrorContext(ctx,
			"failed to end timed out run",
			"run_id", run.ID,
			"job_id", run.JobID,
			"error", err,
		)
		return
	}
	applyTerminalRunFields(run, targetStatus, fields)
	e.recordTerminalRunCost(ctx, job, run)
	e.emit(ctx, newTerminalRunEvent(EventTimedOut, run, job, targetStatus, execTrace))
	e.notifyWorkflowCallback(ctx, run)

	// Trigger on_failure job/workflow if configured.
	if e.onCompleteTrigger != nil {
		e.onCompleteTrigger.MaybeTriggerOnFailure(ctx, run, job, executionTimedOutError)
	}
}

// captureExhaustedTimeout reports a run whose last attempt timed out.
func (e *Executor) captureExhaustedTimeout(run *domain.JobRun, policy executionPolicy) {
	sentry.WithScope(func(scope *sentry.Scope) {
		e.applyWorkerSentryScope(scope, run, nil)
		scope.SetLevel(sentry.LevelWarning)
		scope.SetContext("timeout", map[string]any{
			"timeout_secs":   policy.timeoutSecs,
			fieldMaxAttempts: policy.maxAttempts,
		})
		scope.SetFingerprint([]string{"run_timed_out", run.JobID})
		sentry.CaptureMessage("run timed out after all retries")
	})
}
