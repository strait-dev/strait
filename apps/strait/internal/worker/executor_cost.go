package worker

import (
	"context"

	"strait/internal/domain"
)

// RunCostRecorder records the flat cost of a run that reached a terminal
// state. Project budgets and the cost reads sum what it records. A nil
// recorder disables cost recording.
type RunCostRecorder interface {
	RecordRunCost(ctx context.Context, projectID, runID string, workerMode bool) error
}

func usesHTTPExecutionMode(mode domain.ExecutionMode) bool {
	switch mode {
	case "", domain.ExecutionModeHTTP:
		return true
	default:
		return false
	}
}

func (e *Executor) recordHTTPRunCost(ctx context.Context, job *domain.Job, run *domain.JobRun) {
	if !usesHTTPExecutionMode(job.ExecutionMode) {
		return
	}
	e.recordTerminalRunCost(ctx, job, run)
}

func (e *Executor) recordWorkerModeCost(ctx context.Context, run *domain.JobRun, job *domain.Job) {
	e.recordTerminalRunCost(ctx, job, run)
}

// recordTerminalRunCost records the run's cost off the completion path. The
// record is tracked by costRecordWG so graceful shutdown waits for it; the
// recorder is idempotent per run, so a retry of the same run records once.
func (e *Executor) recordTerminalRunCost(ctx context.Context, job *domain.Job, run *domain.JobRun) {
	if e.runCostRecorder == nil || job == nil || run == nil {
		return
	}
	costCtx := context.WithoutCancel(ctx)
	workerMode := job.ExecutionMode == domain.ExecutionModeWorker
	e.costRecordWG.Go(func() {
		if err := e.runCostRecorder.RecordRunCost(costCtx, job.ProjectID, run.ID, workerMode); err != nil {
			e.logger.Warn("failed to record run cost",
				"run_id", run.ID,
				"project_id", job.ProjectID,
				"execution_mode", job.ExecutionMode,
				"error", err,
			)
		}
	})
}
