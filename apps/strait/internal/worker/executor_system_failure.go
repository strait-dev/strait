package worker

import (
	"context"
	"time"

	"github.com/getsentry/sentry-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"

	"strait/internal/domain"
	"strait/internal/store"
)

func (e *Executor) handleSystemFailure(ctx context.Context, run *domain.JobRun, reason string) {
	ctx, span := otel.Tracer("strait").Start(ctx, "executor.HandleSystemFailure")
	defer span.End()
	span.SetStatus(codes.Error, reason)
	addWorkerRunBreadcrumb(ctx, "worker.dispatch", "run system failure", run, nil, map[string]any{
		fieldFailureReason: string(domain.FailureReasonSystemError),
	})

	sentry.WithScope(func(scope *sentry.Scope) {
		e.applyWorkerSentryScope(scope, run, map[string]any{fieldFailureReason: string(domain.FailureReasonSystemError)})
		scope.SetLevel(sentry.LevelError)
		scope.SetFingerprint([]string{"system_failure", reason})
		sentry.CaptureMessage("system failure: " + reason)
	})

	transition := newSystemFailureTransition(run, reason, time.Now())
	transition.to = e.deadLetterTarget(ctx, run, transition.fields)
	err := e.endRun(ctx, run, transition)
	run.FinishedAt = &transition.finished
	if err != nil {
		e.logger.ErrorContext(ctx,
			"failed to mark system failure",
			"run_id", run.ID,
			"job_id", run.JobID,
			"error", err,
		)
		return
	}
	run.Status = transition.to
	run.FailureReason = domain.FailureReasonSystemError
	e.emit(ctx, newSystemFailedRunEvent(run, transition))
	e.notifyWorkflowCallback(ctx, run)
	// No webhook for system failures - job may not be available.
}

// handleSystemFailureWithJob wraps handleSystemFailure and additionally fires
// on_failure triggers when the job is available. Some system failure paths
// (panic recovery, job-not-found) don't have the job object, so the base
// handleSystemFailure cannot require it.
func (e *Executor) handleSystemFailureWithJob(ctx context.Context, run *domain.JobRun, job *domain.Job, reason string) {
	e.handleSystemFailure(ctx, run, reason)
	if job != nil && e.onCompleteTrigger != nil {
		e.onCompleteTrigger.MaybeTriggerOnFailure(ctx, run, job, reason)
	}
}

// endRun writes the move of a run that ends outside the completion of a call. A dead letter that
// has to make room goes through the completion batch, whose transaction trims the queue.
func (e *Executor) endRun(ctx context.Context, run *domain.JobRun, transition systemFailureTransition) error {
	var limits domain.DLQLimits
	if transition.to == domain.RunStateDeadLetter {
		limits = e.deadLetterTrim()
	}
	if limits == (domain.DLQLimits{}) {
		return e.store.UpdateRunStatus(ctx, run.ID, transition.from, transition.to, transition.fields)
	}
	return e.completions.submit(ctx, store.RunMove{
		RunID:            run.ID,
		From:             transition.from,
		To:               transition.to,
		Fields:           transition.fields,
		Claim:            store.RunClaim(ctx, run.ID),
		DeadLetterLimits: limits,
	})
}
