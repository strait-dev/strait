package grpc

import (
	"context"
	"log/slog"

	workerv1 "strait/internal/api/grpc/proto/workerv1"
	"strait/internal/domain"
	"strait/internal/store"
)

// keepAnswerToAbortedTask records what a worker answered after the server ended
// its call because the run was canceled or had timed out. The run does not
// change, and no slot is credited: ending the call already did that.
func (s *workerService) keepAnswerToAbortedTask(ctx context.Context, run *domain.JobRun, workerID string, tr *workerv1.TaskResult) bool {
	if run.Status != domain.RunStateCanceled && run.Status != domain.RunStateTimedOut {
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
		slog.Warn("grpc late task result: ownership lookup failed", "worker_id", workerID, "run_id", run.ID, "error", err)
		return false
	}
	if !found {
		return false
	}
	if _, err := finalizer.FinalizeWorkerRunResult(ctx, run.ID, tr.GetStatus(), tr.GetErrorMessage(), copyJSONBytes(tr.GetOutputJson())); err != nil {
		slog.Warn("grpc late task result: not recorded", "worker_id", workerID, "run_id", run.ID, "error", err)
	}
	return true
}
