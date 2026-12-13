package workers

import (
	"context"
	"log/slog"

	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// keepLateAnswer records what a worker answered after its call was ended, if the run of the call has ended
// too. Any other answer to a call that is not open is dropped, and the worker is told. The run does not
// change, and no slot is credited: ending the call already did that.
//
// A process with an executor settles the answer at once. A gateway moves no run and writes none of its
// history, so it leaves the answer to the sweep of an engine, like any other that nobody applied.
func (s *workerService) keepLateAnswer(ctx context.Context, workerID, projectID string, tr *workerv1.TaskResult) error {
	task, recorded, err := s.queries.RecordLateWorkerAnswer(ctx, answerOf(tr, workerID, projectID, s.gatewayID()))
	if err != nil {
		return err
	}
	if !recorded {
		slog.WarnContext(ctx, "grpc task result: rejected, the worker has no such open assignment",
			fieldWorkerID, workerID, "run_id", tr.GetRunId(), "assignment_id", tr.GetAssignmentId(), "attempt", tr.GetAttempt())
		s.tellStale(projectID, workerID, tr)
		return nil
	}
	s.finalizeStored(ctx, task, tr)
	return nil
}

// tellStale tells the worker that its answer was dropped. Every reason gets this one text: a call that
// does not exist, one of another worker or project, and one that is closed must look the same.
func (s *workerService) tellStale(projectID, workerID string, tr *workerv1.TaskResult) {
	s.sendError(projectID, workerID, &workerv1.ErrorDetail{
		Code:  workerv1.ErrorCode_ERROR_CODE_STALE_ASSIGNMENT,
		RunId: publicRunID(tr.GetRunId()), AssignmentId: tr.GetAssignmentId(),
		Message: "the answer was dropped: the worker has no such open call",
	})
}

// finalizeStored has the executor of this process settle a result that is stored with its assignment. The
// sweep settles it when the executor fails, or when this process has none: a gateway never has, and any
// other process not for a moment at startup.
func (s *workerService) finalizeStored(ctx context.Context, task domain.WorkerTask, tr *workerv1.TaskResult) {
	finalizer := s.finalizer()
	if finalizer == nil {
		return
	}
	taskStatus, err := finalizer.FinalizeWorkerRunResult(ctx, task, *taskResult(task.ID, tr))
	if err != nil {
		slog.Warn("grpc task result: finalizer failed; the sweep takes the stored result",
			"task_id", task.ID, "run_id", task.RunID, fieldError, err)
		return
	}
	if err := s.queries.UpdateWorkerTaskStatus(ctx, task.ID, taskStatus); err != nil {
		slog.Warn("grpc task result: update worker_task status failed",
			"task_id", task.ID,
			"run_id", task.RunID,
			"status", taskStatus,
			fieldError, err,
		)
	}
}
