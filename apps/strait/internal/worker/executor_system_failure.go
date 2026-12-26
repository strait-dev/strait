package worker

import (
	"context"
	"time"

	"github.com/getsentry/sentry-go"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
)

func (e *Executor) handleSystemFailure(ctx context.Context, run *domain.JobRun, reason string) {
	ctx, span := telemetry.StartSpan(ctx, "executor.HandleSystemFailure")
	defer span.End()
	telemetry.FailSpanDefect(span, string(domain.FailureReasonSystemError))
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
	transition.to = e.deadLetterTarget(ctx, run, &transition.fields)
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
	applyTerminalRunFields(run, transition.to, &transition.fields)
	e.emit(ctx, newSystemFailedRunEvent(run, transition))
	e.notifyStepEnd(ctx, run, &transition.fields)
	// No webhook for system failures - job may not be available.
}

// endRun writes the move of a run that ends outside the completion of a call. A dead letter that
// has to make room goes through the completion batch, whose transaction trims the queue.
func (e *Executor) endRun(ctx context.Context, run *domain.JobRun, transition systemFailureTransition) error {
	var limits domain.DLQLimits
	if transition.to == domain.RunStateDeadLetter {
		limits = e.deadLetterTrim()
	}
	return e.retryRunWrite(ctx, run, func(ctx context.Context) error {
		if limits == (domain.DLQLimits{}) {
			return e.store.UpdateRunStatus(ctx, run.ID, transition.from, transition.to, transition.fields.Map())
		}
		return e.completions.submit(ctx, store.RunMove{
			RunID:            run.ID,
			From:             transition.from,
			To:               transition.to,
			Fields:           transition.fields,
			Claim:            store.RunClaim(ctx, run.ID),
			DeadLetterLimits: limits,
		})
	})
}
