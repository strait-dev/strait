package worker

import (
	"context"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// RunCostRecorder records the flat cost of a run that reached a terminal
// state. Project budgets and the cost reads sum what it records. A nil
// recorder disables cost recording.
type RunCostRecorder interface {
	RecordRunCost(ctx context.Context, projectID, runID string, workerMode bool) error
}

// runCostTimeout bounds one run's cost write, its retries included. A write that outlasts it
// stops, and the debt the final move left is recorded by the sweep.
const runCostTimeout = 30 * time.Second

// costOwedBy returns the cost a run's final move writes with it. A run no budget applies to has
// its cost written by the move itself; any other owes it from the moment the move commits, so a
// process killed before it records the cost leaves the debt for the sweep
// (usage.RunCostRecorder.SweepOwed). It is nil when no recorder is set.
func (e *Executor) costOwedBy(job *domain.Job) *store.RunCostOwed {
	if e.runCostRecorder == nil || job == nil {
		return nil
	}
	if job.ExecutionMode == domain.ExecutionModeWorker {
		return &store.RunCostOwed{WorkerMode: true, AmountMicroUSD: domain.WorkerRunCostMicroUSD}
	}
	return &store.RunCostOwed{AmountMicroUSD: domain.HTTPRunCostMicroUSD}
}

// noteCostSettled remembers that the move which finished the run wrote its cost, so the
// recorder that follows the move has nothing to write.
func (e *Executor) noteCostSettled(runID string) {
	e.costSettled.Store(runID, struct{}{})
}

// recordTerminalRunCost records the cost of a run whose final move committed, off the
// completion path. The record is tracked by costRecordWG so graceful shutdown waits for it; the
// recorder is idempotent per run, so a retry of the same run records once, and the write that
// records it clears the debt the move left.
func (e *Executor) recordTerminalRunCost(ctx context.Context, job *domain.Job, run *domain.JobRun) {
	if e.runCostRecorder == nil || job == nil || run == nil {
		return
	}
	if _, settled := e.costSettled.LoadAndDelete(run.ID); settled {
		return
	}
	// The write outlives the call that finished the run, so it keeps none of that call's
	// cancellation. It runs under a limit of its own, held to the run's project.
	costCtx := store.ProjectScopedContext(context.WithoutCancel(ctx), job.ProjectID)
	workerMode := job.ExecutionMode == domain.ExecutionModeWorker
	e.costRecordWG.Go(func() {
		bounded, cancel := context.WithTimeout(costCtx, runCostTimeout)
		defer cancel()
		if err := e.runCostRecorder.RecordRunCost(bounded, job.ProjectID, run.ID, workerMode); err != nil {
			e.logger.Warn("failed to record run cost",
				"run_id", run.ID,
				"project_id", job.ProjectID,
				"execution_mode", job.ExecutionMode,
				"error", err,
			)
		}
	})
}
