package main

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/sourcegraph/conc"

	"strait/internal/config"
	"strait/internal/queue"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/wake"
	"strait/internal/worker"
	"strait/internal/workers"
)

// gatewaysDeliver says whether a gateway sends its workers the tasks other processes wrote. While
// it does not, the executor of a gateway claims the runs of its own workers, and an engine that
// claimed them too would give one run two owners.
const gatewaysDeliver = false

// applyGatewaysToExecutorConfig lets the executor of a process without streams send worker-mode
// runs to the workers of every gateway. Without it the executor leaves those runs queued. Call stop
// once the executor has drained.
func applyGatewaysToExecutorConfig(execCfg *worker.ExecutorConfig, deps workerRuntimeDeps) (stop func()) {
	if !gatewaysDeliver || deps.workerPlane != nil {
		return func() {}
	}
	sender, live, stop := startEngineSender(deps.config, deps.dispatch.queries, deps.dispatch.pool)
	execCfg.QueueSnapshotter = live
	execCfg.WorkerDispatcher = sender
	return stop
}

// startEngineSender starts what an engine needs to send runs to other processes: the listener that
// wakes it when a task is closed, the sender of its own wakes, and the watch over its tasks. They
// outlive the shutdown signal, because the drain of the executor still waits for tasks, and end
// with stop.
func startEngineSender(cfg *config.Config, queries *store.Queries, db wake.Execer) (sender *workers.Sender, live *workers.LiveWorkers, stop func()) {
	// New in every process, so the tasks of an earlier one are never taken for this one's.
	engineID := uuid.Must(uuid.NewV7()).String()
	answers := queue.NewQueueNotifier(listenURL(cfg), slog.Default()).ForChannel(workers.EngineChannel(engineID))
	gateways := wake.NewNodes(slog.Default())
	live = workers.NewLiveWorkers(queries, engineID)
	sender = workers.NewSender(queries, live, engineID, answers.Wake(), gateways.Wake)

	ctx, cancel := context.WithCancel(store.PlatformContext(context.Background(), store.PlatformExecutor))
	var loops conc.WaitGroup
	loops.Go(func() { answers.Run(ctx) })
	loops.Go(func() { gateways.Run(ctx, db) })
	loops.Go(func() { sender.Run(ctx) })
	return sender, live, func() {
		cancel()
		loops.Wait()
	}
}

const (
	lateResultsJob          = "late worker results"
	lateResultsLockID int64 = 900_100_073
)

// lateResultFinalizer is the executor of this process once it has one. The scheduler is built from
// the same dependencies and starts after it.
type lateResultFinalizer struct {
	executor atomic.Pointer[worker.Executor]
}

func (f *lateResultFinalizer) set(exec *worker.Executor) {
	if f != nil {
		f.executor.Store(exec)
	}
}

func (f *lateResultFinalizer) get() workers.WorkerRunResultFinalizer {
	if exec := f.executor.Load(); exec != nil {
		return exec
	}
	return nil
}

// newLateResultsJob finalizes the worker results whose engine died or gave up before it applied
// them. One engine at a time makes the pass.
func newLateResultsJob(deps workerRuntimeDeps) scheduler.Job {
	return scheduler.Job{
		Name:     lateResultsJob,
		Interval: deps.config.WorkerDisconnectSweepInterval,
		LockID:   lateResultsLockID,
		Locker:   deps.queries,
		Logger:   slog.Default(),
		Pass: func(ctx context.Context) error {
			cutoff := time.Now().Add(-deps.config.WorkerHeartbeatTimeout)
			workers.RecoverLateResults(ctx, deps.queries, deps.lateResults.get, cutoff)
			return nil
		},
	}
}
