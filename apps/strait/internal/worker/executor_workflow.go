package worker

import (
	"context"
	"errors"
	"time"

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
	defer e.heartbeat.Deregister(run.ID, run.ClaimGeneration)
	move, err := e.workflowCalls.RunCall(ctx, run.ID, run.ClaimGeneration)
	if err != nil {
		e.logger.Error("workflow call failed", "run_id", run.ID, "error", err)
		return
	}
	if move.To != "" {
		e.logger.Debug("workflow call ended", "run_id", run.ID, "state", string(move.To))
	}
}

// WorkflowAdmissionEnds ends the claim of a workflow run that admission stopped before its call. The workflows
// engine implements it beside WorkflowCaller.
type WorkflowAdmissionEnds interface {
	// RefuseCall fails the run: a budget refuses it, now and on a retry.
	RefuseCall(ctx context.Context, runID string, claim int64, reason string) (store.WorkflowCallMove, error)
	// DeferCall queues the run again delay after now, by the database clock, without spending an attempt: its
	// limits could not be read.
	DeferCall(ctx context.Context, runID string, claim int64, delay time.Duration) (store.WorkflowCallMove, error)
}

// admitWorkflowCall applies the RunAdmission to the claim of a workflow run, before its call, as admitRun does for
// a job run (specs/budgets, WorkflowAdmits). Each claim is one call. A held run was paused with its open hold by
// the admission itself; a refused one fails; one whose limits could not be read is queued again after
// admissionRetryDelay. It reports false when the call must not be made.
func (e *Executor) admitWorkflowCall(ctx context.Context, run *domain.JobRun) (func(), bool) {
	if e.runAdmission == nil || e.workflowCalls == nil {
		return nil, true
	}
	release, err := e.runAdmission.AdmitRun(ctx, nil, run)
	if err == nil {
		return release, true
	}
	ends, _ := e.workflowCalls.(WorkflowAdmissionEnds)
	switch {
	case errors.Is(err, ErrRunHeld):
		e.logger.Info("workflow run held by limit", "run_id", run.ID, "project_id", run.ProjectID, "error", err)
	case errors.Is(err, ErrRunRefused):
		e.logger.Warn("workflow run refused by limit", "run_id", run.ID, "project_id", run.ProjectID, "error", err)
		if ends != nil {
			if _, endErr := ends.RefuseCall(ctx, run.ID, run.ClaimGeneration, err.Error()); endErr != nil {
				e.logger.Error("failed to end a refused workflow run", "run_id", run.ID, "error", endErr)
			}
		}
	default:
		e.logger.Warn("workflow run admission could not be checked", "run_id", run.ID, "project_id", run.ProjectID, "error", err)
		// Without an end, the claim stays and the lease sweep hands the run on, as for a call the engine cannot make.
		if ends != nil {
			writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), admissionRequeueTimeout)
			defer cancel()
			if _, endErr := ends.DeferCall(writeCtx, run.ID, run.ClaimGeneration, admissionRetryDelay); endErr != nil {
				e.logger.Error("failed to requeue a workflow run whose admission could not be checked", "run_id", run.ID, "error", endErr)
			}
		}
	}
	return nil, false
}

// admitAndCallWorkflow makes the call of a claimed workflow run once its admission let it through, and gives back
// what the admission reserved after the call.
func (e *Executor) admitAndCallWorkflow(ctx context.Context, run *domain.JobRun) {
	ctx = store.ContextWithRunTrace(ctx, run.Metadata)
	release, ok := e.admitWorkflowCall(ctx, run)
	if !ok {
		return
	}
	if release != nil {
		defer release()
	}
	e.executeWorkflowCall(ctx, run)
}
