package worker

import (
	"context"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
)

// WorkflowCaller makes one call of a workflow run the executor claimed and ends it, over HTTP or on a worker.
// The workflows module implements it; a workflow run never goes through the job dispatch path.
type WorkflowCaller interface {
	RunCall(ctx context.Context, runID string, claim int64) (store.WorkflowCallMove, error)
	// FinishWorkerCall ends the call claim made of a run with a worker's answer that came when nobody waited.
	FinishWorkerCall(ctx context.Context, runID string, claim int64, result workertask.Result) (store.WorkflowCallMove, error)
}

// SetWorkflowCaller sets what makes the calls of workflow runs. It is called before Start.
func (e *Executor) SetWorkflowCaller(caller WorkflowCaller) { e.workflowCalls = caller }

// executeWorkflowCall hands a claimed workflow run to the workflow engine. A run the engine cannot call keeps its
// claim: the lease sweep hands it on, so no call is lost and none is made twice at once.
func (e *Executor) executeWorkflowCall(ctx context.Context, run *domain.JobRun) {
	if e.workflowCalls == nil {
		e.logger.Error("a workflow run was claimed by an executor without a workflow engine", "run_id", run.ID)
		return
	}
	// A call may last up to its timeout with no journal save, the only other write that renews the lease, and
	// STALE_THRESHOLD is shorter than the default call timeout: the heartbeat keeps the claim while the call is
	// open, over HTTP and on a worker, as for a job attempt. A drain keeps beating it until the call ends
	// (specs/runs and specs/drain, beatWorkflow).
	e.heartbeat.RegisterClaim(run.ID, run.ClaimGeneration)
	defer e.heartbeat.Deregister(run.ID)
	move, err := e.workflowCalls.RunCall(ctx, run.ID, run.ClaimGeneration)
	if err != nil {
		e.logger.Error("workflow call failed", "run_id", run.ID, "error", err)
		return
	}
	if move.To != "" {
		e.logger.Debug("workflow call ended", "run_id", run.ID, "state", string(move.To))
	}
}
