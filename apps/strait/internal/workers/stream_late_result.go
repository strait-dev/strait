package workers

import (
	"context"
	"log/slog"

	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// keepAnswerToAbortedTask hands the finalizer what a worker answered after the
// server ended its call and the run had ended. The run does not change, and no
// slot is credited: ending the call already did that.
func (s *workerService) keepAnswerToAbortedTask(ctx context.Context, run *domain.JobRun, workerID string, tr *workerv1.TaskResult) bool {
	if !run.Status.IsTerminal() {
		return false
	}
	finalizer := s.finalizer()
	if finalizer == nil {
		return false
	}
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return false
	}
	found, err := s.queries.HasAbortedWorkerTask(ctx, scope, tr.GetAssignmentId(), workerID, run.ID, int(tr.GetAttempt()))
	if err != nil {
		slog.Warn("grpc late task result: ownership lookup failed", fieldWorkerID, workerID, "run_id", run.ID, fieldError, err)
		return false
	}
	if !found {
		return false
	}
	if _, err := finalizer.FinalizeWorkerRunResult(ctx, domain.WorkerTask{
		ID: tr.GetAssignmentId(), RunID: run.ID, ProjectID: run.ProjectID, Attempt: int(tr.GetAttempt()),
	}, *taskResult(tr.GetAssignmentId(), tr)); err != nil {
		slog.Warn("grpc late task result: not recorded", fieldWorkerID, workerID, "run_id", run.ID, fieldError, err)
	}
	return true
}
