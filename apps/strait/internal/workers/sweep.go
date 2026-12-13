package workers

import (
	"context"
	"log/slog"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

const staleOfflineWorkerDeleteAfter = 24 * time.Hour

// lostWorkerTaskReason is the error of an attempt the sweep gives up: its worker went silent, or
// the process that waited for its result died.
const lostWorkerTaskReason = "worker or its server was lost before the result arrived"

// sweepStatementTimeout bounds each statement of a sweep pass. The claim and the recovery lock
// the task rows they move in id order and wait for a row another writer holds, so a holder that
// stalled would otherwise stop the sweep loop, and with it the recovery of every worker's tasks,
// for as long as it lives. A statement that runs out of time leaves its rows for the next pass.
var sweepStatementTimeout = 30 * time.Second

// sweepStatement returns the context of one statement of a sweep pass.
func sweepStatement(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, sweepStatementTimeout)
}

type workerSweepQueries interface {
	recoveredRunLoader
	RecoverStaleWorkerTasksExceptRefs(ctx context.Context, cutoff time.Time, reason string, activeWorkers []store.ActiveWorkerRef) (store.LostWorkerTasks, error)
	EvictStaleWorkersExceptRefs(ctx context.Context, cutoff time.Time, activeWorkers []store.ActiveWorkerRef) (int64, error)
	DeleteStaleOfflineWorkers(ctx context.Context, cutoff time.Time) (int64, error)
}

// ResultRecoveryStore holds the results no process applied; store.Queries is the implementation.
type ResultRecoveryStore interface {
	ClaimRecoverableWorkerTaskResults(ctx context.Context, cutoff time.Time, limit int) ([]domain.WorkerTask, error)
	ResetWorkerTaskFinalizingToResultReceived(ctx context.Context, taskID string) error
	UpdateWorkerTaskStatus(ctx context.Context, taskID string, status domain.WorkerTaskStatus) error
}

const (
	defaultSweepInterval         = 10 * time.Second
	defaultSweepHeartbeatTimeout = 30 * time.Second
)

// runSweep periodically deletes workers rows whose last heartbeat is older
// than heartbeatTimeout, indicating the worker disconnected without a clean
// deregister (e.g. network partition). This loop complements the in-memory
// Deregister path: it cleans up DB rows that outlive a crashed replica.
func runSweep(
	ctx context.Context,
	registry *ConnectionRegistry,
	q workerSweepQueries,
	heartbeatTimeout time.Duration,
	interval time.Duration,
	readyRunQueue ReadyRunEnqueuer,
) {
	if interval <= 0 {
		interval = defaultSweepInterval
	}
	if heartbeatTimeout <= 0 {
		heartbeatTimeout = defaultSweepHeartbeatTimeout
	}
	t := time.NewTicker(interval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			sweepOnce(ctx, registry, q, heartbeatTimeout, readyRunQueue)
		}
	}
}

func sweepOnce(
	ctx context.Context,
	registry *ConnectionRegistry,
	q workerSweepQueries,
	heartbeatTimeout time.Duration,
	readyRunQueue ReadyRunEnqueuer,
) {
	cutoff := time.Now().Add(-heartbeatTimeout)
	// A stream that stayed connected but silent past the heartbeat window is
	// stale: end it so its cleanup requeues the open calls and removes the
	// worker from selection.
	if registry != nil {
		if n := registry.AbortSilentStreams(cutoff); n > 0 {
			slog.Warn("grpc sweep: closed streams silent past the heartbeat timeout", "count", n)
		}
	}
	connectedWorkers := connectedWorkerRefs(registry)
	recoverCtx, recoverCancel := sweepStatement(ctx)
	lost, err := q.RecoverStaleWorkerTasksExceptRefs(recoverCtx, cutoff, lostWorkerTaskReason, connectedWorkers)
	recoverCancel()
	if err != nil {
		slog.Warn("grpc sweep: recover stale worker tasks failed", fieldError, err)
		return
	}
	if lost.Tasks > 0 {
		slog.Info("grpc sweep: recovered stale worker tasks", "count", lost.Tasks)
		enqueueRecoveredWorkerRuns(ctx, q, readyRunQueue, lost.RequeuedRunIDs, "grpc sweep")
	}
	evictCtx, evictCancel := sweepStatement(ctx)
	n, err := q.EvictStaleWorkersExceptRefs(evictCtx, cutoff, connectedWorkers)
	evictCancel()
	if err != nil {
		slog.Warn("grpc sweep: evict stale workers failed", fieldError, err)
		return
	}
	if n > 0 {
		slog.Info("grpc sweep: evicted stale workers", "count", n)
	}
	deleteCutoff := time.Now().Add(-staleOfflineWorkerDeleteAfter)
	deleteCtx, deleteCancel := sweepStatement(ctx)
	deleted, err := q.DeleteStaleOfflineWorkers(deleteCtx, deleteCutoff)
	deleteCancel()
	if err != nil {
		slog.Warn("grpc sweep: delete stale offline workers failed", fieldError, err)
		return
	}
	if deleted > 0 {
		slog.Info("grpc sweep: deleted stale offline workers", "count", deleted)
	}
}

// RecoverLateResults finalizes the results that reached a task row before cutoff and that the
// process waiting for them never applied, because it died or gave up. Only an engine moves runs, so
// one engine of a deployment makes this pass. finalizer returns nil while the process has none, and
// then nothing is claimed.
func RecoverLateResults(
	ctx context.Context,
	q ResultRecoveryStore,
	finalizer func() WorkerRunResultFinalizer,
	cutoff time.Time,
) {
	if finalizer == nil {
		return
	}
	runFinalizer := finalizer()
	if runFinalizer == nil {
		return
	}
	// Only the claim has a deadline: the tasks it returns are finalized with the caller's context,
	// so a pass that ran out of time never leaves a claimed task behind.
	claimCtx, claimCancel := sweepStatement(ctx)
	tasks, err := q.ClaimRecoverableWorkerTaskResults(claimCtx, cutoff, 100)
	claimCancel()
	if err != nil {
		slog.Warn("late worker results: claim recoverable worker results failed", fieldError, err)
		return
	}
	for i := range tasks {
		task := &tasks[i]
		recoverResultHandoff(ctx, q, runFinalizer, *task)
	}
}

// recoverResultHandoff finalizes one claimed result, and gives the claim back
// when it cannot.
func recoverResultHandoff(ctx context.Context, q ResultRecoveryStore, runFinalizer WorkerRunResultFinalizer, task domain.WorkerTask) {
	if task.Result == nil {
		if resetErr := q.ResetWorkerTaskFinalizingToResultReceived(ctx, task.ID); resetErr != nil {
			slog.Warn("late worker results: reset malformed worker result claim failed", "task_id", task.ID, fieldError, resetErr)
		}
		return
	}
	taskStatus, err := runFinalizer.FinalizeWorkerRunResult(ctx, task.RunID, task.Result.Status, task.Result.Error, task.Result.Output)
	if err != nil {
		slog.Warn("late worker results: finalize recoverable worker result failed",
			"task_id", task.ID,
			"run_id", task.RunID,
			fieldError, err,
		)
		if resetErr := q.ResetWorkerTaskFinalizingToResultReceived(ctx, task.ID); resetErr != nil {
			slog.Warn("late worker results: reset worker result recovery claim failed", "task_id", task.ID, fieldError, resetErr)
		}
		return
	}
	if err := q.UpdateWorkerTaskStatus(ctx, task.ID, taskStatus); err != nil {
		slog.Warn("late worker results: update recovered worker task status failed",
			"task_id", task.ID,
			"run_id", task.RunID,
			"status", taskStatus,
			fieldError, err,
		)
	}
}

func connectedWorkerRefs(registry *ConnectionRegistry) []store.ActiveWorkerRef {
	if registry == nil {
		return nil
	}
	workers := registry.Snapshot()
	refs := make([]store.ActiveWorkerRef, 0, len(workers))
	for i := range workers {
		worker := &workers[i]
		if worker.WorkerID != "" && worker.ProjectID != "" {
			refs = append(refs, store.ActiveWorkerRef{
				WorkerID:  worker.WorkerID,
				ProjectID: worker.ProjectID,
			})
		}
	}
	return refs
}
