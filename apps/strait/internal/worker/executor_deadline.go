package worker

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
)

const runTimedOutError = "run timeout exceeded"

type runDescendantCanceler interface {
	CancelDescendantsOfRuns(ctx context.Context, parentIDs []string, finishedAt time.Time, reason string) (store.CanceledDescendants, error)
}

// dependentsReleaser is a pipeline callback that queues the runs that wait for an end of a job.
type dependentsReleaser interface {
	ReleaseDependents(ctx context.Context, jobIDs ...string)
}

type lateResultRecorder interface {
	RecordLateRunResult(ctx context.Context, scope store.ProjectScope, runID string, attempt int, late json.RawMessage) (bool, error)
}

var (
	_ runDescendantCanceler = (*store.Queries)(nil)
	_ lateResultRecorder    = (*store.Queries)(nil)
)

// attemptContext bounds the calls of one attempt by the attempt timeout and by
// what is left of the run timeout.
func attemptContext(ctx context.Context, run *domain.JobRun, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithDeadline(ctx, run.AttemptDeadline(time.Now(), timeout))
}

// endPastDeadline ends a run whose run timeout passed before its call was sent, and reports whether
// it had. Nothing was sent, so nothing counts against the endpoint.
func (e *Executor) endPastDeadline(ctx context.Context, run *domain.JobRun, job *domain.Job) bool {
	if !run.PastDeadline(time.Now()) {
		return false
	}
	e.handleRunTimeout(ctx, run, job, nil)
	return true
}

// runContext bounds what one run reads for itself by its run timeout. A read that other runs wait
// for too takes the context of the dispatch instead: the deadline of one run must not fail it for
// the others.
func runContext(ctx context.Context, run *domain.JobRun) (context.Context, context.CancelFunc) {
	now := time.Now()
	left, bounded := run.TimeLeft(now)
	if !bounded {
		return ctx, func() {}
	}
	return context.WithDeadline(ctx, now.Add(left))
}

// handleRunTimeout ends a run whose run timeout passed during its call. No
// attempt is left to spend, whatever the budget says.
func (e *Executor) handleRunTimeout(ctx context.Context, run *domain.JobRun, job *domain.Job, execTrace *domain.ExecutionTrace) {
	ctx, span := telemetry.StartSpan(ctx, "executor.HandleRunTimeout")
	defer span.End()
	telemetry.FailSpanExpected(span, telemetry.SpanCodeTimeout)
	e.logger.WarnContext(ctx, "run timeout exceeded", "run_id", run.ID, "job_id", run.JobID, "attempt", run.Attempt)

	now := time.Now()
	fields := new(terminalStatusFields(now, runTimedOutError, domain.FailureReasonNone))
	run.FinishedAt = &now
	run.Status = domain.RunStateTimedOut
	e.addExecutionTrace(fields, domain.RunStateTimedOut, execTrace)
	if err := e.completeRunWithWebhook(ctx, run, job, domain.RunStateTimedOut, fields); err != nil {
		telemetry.FailSpan(span, err)
		e.logger.ErrorContext(ctx, "failed to end run past its run timeout", "run_id", run.ID, "job_id", run.JobID, "error", err)
		return
	}

	e.cancelDescendants(ctx, run)
	applyTerminalRunFields(run, domain.RunStateTimedOut, fields)
	e.recordTerminalRunCost(ctx, job, run)
	e.emit(ctx, newTerminalRunEvent(EventTimedOut, run, job, domain.RunStateTimedOut, execTrace))
	e.notifyStepEnd(ctx, run, fields)
}

// cancelDescendants cancels the runs below a run that timed out. It runs after the end of the run has
// committed, so a failure here, or a process that stops before it, leaves them to the run_deadline timer of
// the run: that fires until they are canceled (pipelines.TimerDriver).
func (e *Executor) cancelDescendants(ctx context.Context, run *domain.JobRun) {
	canceler, ok := e.store.(runDescendantCanceler)
	if !ok {
		return
	}
	canceled, err := canceler.CancelDescendantsOfRuns(ctx, []string{run.ID}, time.Now(), "parent run timed out")
	if err != nil {
		e.logger.Error("failed to cancel children of a timed out run, its deadline timer cancels them", "run_id", run.ID, "error", err)
		return
	}
	if releaser, ok := e.pipelineCallback.(dependentsReleaser); ok && len(canceled.JobIDs) > 0 {
		releaser.ReleaseDependents(ctx, canceled.JobIDs...)
	}
}

// lateResult is what a call answered after its run had been canceled or had
// timed out.
type lateResult struct {
	Status string          `json:"status"`
	Result json.RawMessage `json:"result,omitempty"`
	// ResultRef is set in place of Result when the run answered with a reference.
	ResultRef *domain.ValueRef `json:"result_ref,omitempty"`
	Error     string           `json:"error,omitempty"`
}

// recordLateResult keeps an answer whose run refused the write. writeErr other
// than a conflict is a failed write, not a late answer.
func (e *Executor) recordLateResult(ctx context.Context, run *domain.JobRun, writeErr error, late lateResult) {
	if !errors.Is(writeErr, store.ErrRunConflict) {
		return
	}
	e.storeLateResult(ctx, run, late)
}

func (e *Executor) storeLateResult(ctx context.Context, run *domain.JobRun, late lateResult) {
	recorder, ok := e.store.(lateResultRecorder)
	if !ok {
		return
	}
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		e.logger.Warn("late result not recorded", "run_id", run.ID, "error", err)
		return
	}
	if domain.CheckStorableJSON(late.Result) != nil {
		late.Result = nil
	}
	late.Error = domain.StorableText(late.Error)
	encoded, err := json.Marshal(late)
	if err != nil {
		e.logger.Warn("late result not recorded", "run_id", run.ID, "error", err)
		return
	}
	// The answer is in hand, so it is kept even when a drain cancels ctx.
	kept, err := recorder.RecordLateRunResult(context.WithoutCancel(ctx), scope, run.ID, run.Attempt, encoded)
	if err != nil {
		e.logger.Warn("late result not recorded", "run_id", run.ID, "error", err)
		return
	}
	if kept {
		e.logger.Info("late result recorded and ignored", "run_id", run.ID, "attempt", run.Attempt, "status", late.Status)
	}
}
