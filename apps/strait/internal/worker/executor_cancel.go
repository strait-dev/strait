package worker

import (
	"context"
	"fmt"

	"strait/internal/domain"
	"strait/internal/store"
)

// recordCall records, right before an HTTP call, that the call goes out: the run then owes its
// cost however it ends. The same statement finds a run canceled since its claim, which the
// heartbeat would only see on its next beat, and recordCall returns domain.ErrRunCanceled so that
// nothing is sent. Worker mode records both with the assignment.
func (e *Executor) recordCall(ctx context.Context, run *domain.JobRun, via store.CallVia) error {
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return fmt.Errorf("record the call of run %s: %w", run.ID, err)
	}
	recorded, err := e.calls.record(ctx, e.store, store.SentCall{Scope: scope, RunID: run.ID, Claim: run.ClaimGeneration, Via: via})
	if err != nil {
		return fmt.Errorf("record the call of run %s: %w", run.ID, err)
	}
	if recorded {
		return nil
	}
	// No open attempt took the record: the run was canceled, or ended some other way.
	canceled, err := e.store.ListCanceledRunIDs(ctx, store.NewSystemScope("worker-dispatch"), []string{run.ID})
	if err != nil {
		return fmt.Errorf("check whether run %s was canceled: %w", run.ID, err)
	}
	if len(canceled) > 0 {
		return domain.ErrRunCanceled
	}
	return nil
}

// withdrawCall takes back the record of a call that was refused before anything was sent. A
// record left behind charges the run, so a failure to remove it is logged.
func (e *Executor) withdrawCall(ctx context.Context, run *domain.JobRun, via store.CallVia) {
	scope, err := store.NewProjectScope(run.ProjectID)
	if err == nil {
		// The call context may be the very one that is over.
		err = e.store.WithdrawCall(context.WithoutCancel(ctx), scope, run.ID, run.ClaimGeneration, via)
	}
	if err != nil {
		e.logger.Warn("failed to withdraw a call that was not sent", "run_id", run.ID, "job_id", run.JobID, "error", err)
	}
}

// sendCall names which call of an attempt a cancel stopped.
type sendCall string

const (
	sendCallPrimary  sendCall = "primary"
	sendCallFallback sendCall = "fallback"
)

// leaveCanceledRun records a call that was not made because the run was canceled after its claim.
// The cancel already moved the run, so nothing is written to it.
func (e *Executor) leaveCanceledRun(ctx context.Context, run *domain.JobRun, mode string, call sendCall) {
	recordCanceledBeforeSend(ctx, mode, call)
	e.logger.Info("run canceled before it was sent",
		"run_id", run.ID, "job_id", run.JobID, "mode", mode, "call", string(call))
}
