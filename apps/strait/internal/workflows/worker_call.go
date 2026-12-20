package workflows

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"google.golang.org/protobuf/proto"

	"strait/internal/dispatch"
	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// The calls of runs whose version runs on workers. The call is the one an HTTP call carries, sent as
// TaskAssignment.workflow_call through the worker plane, which picks a connected worker that lists the workflow
// in the code version of the run. The worker's TaskResult.workflow_outcome comes back as the outcome document of
// an HTTP call, so it is read by ParseOutcome and ended by End, under the lock of the run, as an HTTP call is.

// versionGoneAfter is how long no connected worker may have had a run's code version, while another version
// of the workflow has been served for as long, before the run is answered version_gone (protocol, section 8).
const versionGoneAfter = time.Minute

// workerVersions is the read of what the workers of a project serve of a workflow. *store.Queries has it.
type workerVersions interface {
	ServedWorkflowVersions(ctx context.Context, scope store.ProjectScope, environmentID, workflow, codeVersion string, cutoff time.Time) (store.WorkflowServed, error)
}

var _ workerVersions = (*store.Queries)(nil)

// workerCall makes one call of run on a worker and reads its answer. Every way it can fail becomes a CallEnd:
// only the end of the call changes the run, and it is fenced by the claim, so a worker that saves after the
// end saves nothing.
func (e *Engine) workerCall(ctx context.Context, scope store.ProjectScope, open *store.WorkflowCallOpen) CallEnd {
	run := open.Run
	if final := CheckLimits(run); final != nil {
		return CallEnd{Final: final}
	}
	budget, timeout := Durations(run)
	body, err := e.callBody(ctx, scope, open, budget, timeout)
	if err != nil {
		return CallEnd{Failure: err, FailureReason: domain.FailureReasonSystemError}
	}
	encoded, err := proto.Marshal(workerCallOf(&body))
	if err != nil {
		return CallEnd{Failure: fmt.Errorf("encode the call: %w", err), FailureReason: domain.FailureReasonSystemError}
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	task, err := dispatch.CallWorkflowWorker(callCtx, e.workers, &workertask.WorkflowCall{
		Run: &domain.JobRun{
			Kind: domain.RunKindWorkflow, ID: run.RunID, JobID: run.WorkflowID, ProjectID: run.ProjectID,
			QueueName: run.Queue, Attempt: run.Attempt, ClaimGeneration: run.Claim, Status: domain.RunStateRunning,
			Payload: run.Payload, PayloadRef: run.PayloadRef, DeadlineAt: run.DeadlineAt,
			ExecutionMode: domain.ExecutionModeWorker,
		},
		EnvironmentID: run.EnvironmentID, Workflow: run.Workflow, CodeVersion: run.CodeVersion,
		IdempotencyKey: run.IdempotencyKey, Timeout: timeout, MaxSteps: body.Limits.Steps, Cleanup: run.Cleanup, Call: encoded,
	})
	switch {
	case err == nil:
		return WorkerAnswer(task)
	case errors.Is(err, dispatch.ErrNoWorkerAvailable), errors.Is(err, dispatch.ErrCallNotSent):
		// ErrNoWorkerForJob is an ErrNoWorkerAvailable too.
		return CallEnd{Unserved: e.unserved(ctx, scope, run)}
	default:
		return workerCallFailure(ctx, err)
	}
}

// unserved says why a call reached no worker. A read that fails says only that it did not: the run then
// waits as when the version may still come.
func (e *Engine) unserved(ctx context.Context, scope store.ProjectScope, run *store.WorkflowCallRun) *Unserved {
	versions, ok := e.db.(workerVersions)
	if !ok {
		return &Unserved{}
	}
	served, err := versions.ServedWorkflowVersions(ctx, scope, run.EnvironmentID, run.Workflow, run.CodeVersion, e.now().Add(-versionGoneAfter))
	if err != nil {
		slog.WarnContext(ctx, "workflow call: read the versions the workers serve", "run_id", run.RunID, "error", err)
		return &Unserved{}
	}
	if served.Served || served.Seen || served.Other == "" {
		return &Unserved{}
	}
	return &Unserved{Gone: true, Other: served.Other}
}

// workerCallFailure is the end of a call whose worker gave no answer.
func workerCallFailure(ctx context.Context, err error) CallEnd {
	switch {
	case ctx.Err() != nil:
		// The engine stops: the end is tried, and if it cannot be written the lease sweep hands the run on.
		return CallEnd{Failure: ctx.Err(), FailureReason: domain.FailureReasonCrash}
	case errors.Is(err, context.DeadlineExceeded):
		return CallEnd{Failure: errors.New("the worker did not answer in time"), FailureReason: failureReasonTimeout}
	case errors.Is(err, dispatch.ErrWorkerLost), errors.Is(err, dispatch.ErrCallRequeued):
		return CallEnd{Failure: errors.New("the worker left before it answered"), FailureReason: domain.FailureReasonCrash}
	default:
		return CallEnd{Failure: fmt.Errorf("the call could not be sent to a worker: %w", err), FailureReason: domain.FailureReasonSystemError}
	}
}

// WorkerAnswer reads what a worker answered to a call: the outcome document the gateway wrote for its
// TaskResult.workflow_outcome. An answer without one did not come from a workflow handler and fails the call.
func WorkerAnswer(task *workertask.Result) CallEnd {
	if task == nil || len(task.Output) == 0 {
		message := "the worker answered without an outcome"
		if task != nil {
			message += ": " + task.FailureMessage()
		}
		return CallEnd{Failure: errors.New(message), FailureReason: failureReasonBadAnswer}
	}
	outcome, err := ParseOutcome(task.Output)
	if err != nil {
		return CallEnd{Failure: err, FailureReason: failureReasonBadAnswer}
	}
	return CallEnd{Outcome: outcome}
}

// FinishWorkerCall ends the call that claim made of a run with an answer that came when nobody waited for it:
// the engine that sent it stopped, or a worker reported it when it connected again. A run that claim no longer
// holds is left alone, and the move is then the zero move.
func (e *Engine) FinishWorkerCall(ctx context.Context, runID string, claim int64, task workertask.Result) (store.WorkflowCallMove, error) {
	run, err := e.db.GetWorkflowCallRun(ctx, runID)
	if err != nil {
		return store.WorkflowCallMove{}, fmt.Errorf("finish workflow call: %w", err)
	}
	if run.Claim != claim || run.State != domain.RunStateRunning {
		return store.WorkflowCallMove{}, nil
	}
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return store.WorkflowCallMove{}, fmt.Errorf("finish workflow call: %w", err)
	}
	return e.End(ctx, scope, run, WorkerAnswer(&task))
}

// workerCallOf is the call as TaskAssignment.workflow_call carries it. The run id, the claim, the attempt,
// the idempotency key, the input and the timeout are fields of the assignment.
func workerCallOf(body *CallBody) *workerv1.WorkflowCall {
	call := &workerv1.WorkflowCall{
		Workflow: body.Workflow, CodeVersion: body.CodeVersion, BudgetMs: body.BudgetMs,
		Journal: journalProtos(body.Journal), Steps: int32(min(body.Steps, maxInt32)), Next: body.Next, //nolint:gosec // bounded above
		Seen: int32(min(body.Seen, maxInt32)), //nolint:gosec // bounded above
		Limits: &workerv1.CallLimits{
			InlineBytes: int32(min(body.Limits.InlineBytes, maxInt32)), //nolint:gosec // bounded above
			Steps:       int32(min(body.Limits.Steps, maxInt32)),       //nolint:gosec // bounded above
			Branches:    int32(min(body.Limits.Branches, maxInt32)),    //nolint:gosec // bounded above
		},
	}
	if c := body.Cleanup; c != nil {
		call.Cleanup = &workerv1.CleanupOf{
			RunId: c.RunID, Journal: journalProtos(c.Journal), Steps: int32(min(c.Steps, maxInt32)), Next: c.Next, //nolint:gosec // bounded above
		}
	}
	return call
}

func journalProtos(rows []JournalStep) []*workerv1.JournalStep {
	out := make([]*workerv1.JournalStep, 0, len(rows))
	for i := range rows {
		out = append(out, journalStepProto(&rows[i]))
	}
	return out
}
