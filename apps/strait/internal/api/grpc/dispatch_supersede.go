package grpc

import (
	"context"
	"log/slog"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

const supersededTaskReason = "worker reconnected without the assigned task"

// supersededTaskStore requeues one assignment and loads its run.
type supersededTaskStore interface {
	RequeueOpenWorkerTask(ctx context.Context, workerID, projectID, taskID, reason string) (int64, error)
	recoveredRunLoader
}

var _ supersededTaskStore = (*store.Queries)(nil)

// requeueSupersededTask returns the run of an assignment queued on a stream that
// a reconnect replaced before sending it. The worker never saw it, and the
// replaced stream's cleanup leaves the worker's tasks alone because the newer
// stream owns the registration. It reports false when the task could not be
// requeued.
func (d *WorkerDispatcher) requeueSupersededTask(ctx context.Context, run *domain.JobRun, workerID, taskID string) bool {
	queries, ok := d.queries.(supersededTaskStore)
	if !ok {
		return false
	}
	requeueCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	count, err := queries.RequeueOpenWorkerTask(requeueCtx, workerID, run.ProjectID, taskID, supersededTaskReason)
	if err != nil {
		slog.Warn("worker dispatch: requeue task of a replaced stream failed",
			"run_id", run.ID,
			fieldWorkerID, workerID,
			"task_id", taskID,
			fieldError, err,
		)
		return false
	}
	if count > 0 {
		slog.Info("worker dispatch: requeued task of a replaced stream",
			"run_id", run.ID,
			fieldWorkerID, workerID,
			"task_id", taskID,
		)
		enqueueRecoveredWorkerRuns(requeueCtx, queries, d.readyRunQueue, []string{run.ID}, "grpc worker reconnect")
	}
	return true
}
