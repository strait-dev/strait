package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"

	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/store"
)

func (e *Executor) handleSuccess(ctx context.Context, run *domain.JobRun, job *domain.Job, result json.RawMessage) error {
	return e.handleSuccessWithStats(ctx, run, job, result, nil, nil)
}

// handleSuccessWithStats ends a run with the result of its call and returns the error of the write. A
// result that the database refused comes back as dispatch.ErrUnstorableResult with the run still
// running: the caller then fails the attempt, for the same write would be refused again.
func (e *Executor) handleSuccessWithStats(
	ctx context.Context,
	run *domain.JobRun,
	job *domain.Job,
	result json.RawMessage,
	execTrace *domain.ExecutionTrace,
	stats *store.JobHealthStats,
) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "executor.HandleSuccess")
	defer span.End()
	addWorkerRunBreadcrumb(ctx, "worker.dispatch", "run completed", run, job, map[string]any{
		"to_status": string(domain.RunStateCompleted),
	})

	transition := e.newSuccessfulRunTransition(run, result, execTrace, time.Now())
	from := run.Status
	run.FinishedAt = &transition.finished
	run.Status = transition.to
	err := e.completeRunWithWebhook(ctx, run, job, transition.to, transition.fields)
	if store.RefusedValue(err) {
		e.logger.ErrorContext(ctx, "the database refused the result of a run", "run_id", run.ID, "job_id", run.JobID, "error", err)
		run.Status, run.FinishedAt = from, nil
		return fmt.Errorf("%w: the database refused it", dispatch.ErrUnstorableResult)
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		e.logger.ErrorContext(ctx,
			"failed to mark run completed",
			"run_id", run.ID,
			"job_id", run.JobID,
			"error", err,
		)
		e.recordLateResult(ctx, run, err, lateResult{Status: string(domain.RunStateCompleted), Result: result, ResultRef: run.ResultRef})
		return err
	}
	applyTerminalRunFields(run, transition.to, transition.fields)
	e.recordTerminalRunCost(ctx, job, run)
	e.recordSuccessfulDispatchSignals(ctx, job, transition)

	e.logger.InfoContext(ctx,
		"run completed",
		"run_id", run.ID,
		"job_id", run.JobID,
		"attempt", run.Attempt,
	)
	e.emit(ctx, newCompletedRunEvent(run, job, execTrace, transition))
	e.notifyStepEnd(ctx, run, transition.fields)

	e.recordSuccessfulLatencyAnomaly(ctx, run, job, transition, stats)
	return nil
}
