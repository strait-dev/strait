package main

import (
	"strait/internal/worker"
	"strait/internal/workers"
)

// This file is the one place that decides how a worker-mode run reaches a
// customer's worker. A worker's stream ends in the process that runs the gRPC
// server, and only that process can send it a task, so the executor that
// dispatches to a worker runs where the streams are: the executor of an all
// process, or the one below in a gateway.

// startWorkerPlaneExecutor runs, in a gateway process, the executor of the runs
// only that process can dispatch: worker-mode runs of the queues whose workers
// hold a stream to its gRPC server. An engine has no streams, so without this a
// split deployment never dispatches them. It claims nothing else, and reports
// its executor and the backlog as an engine does.
func startWorkerPlaneExecutor(deps workerRuntimeDeps) {
	if deps.workerPlane == nil {
		return
	}
	observeExecutor(deps, startExecutor(deps, true))
}

// applyWorkerPlaneToExecutorConfig lets an executor dispatch to the workers
// connected to workerPlane. Without one it leaves worker-mode runs queued.
func applyWorkerPlaneToExecutorConfig(execCfg *worker.ExecutorConfig, workerPlane *workers.Server, jwtSigningKey string) {
	if execCfg == nil || workerPlane == nil {
		return
	}
	execCfg.QueueSnapshotter = workerPlane.Registry()
	execCfg.WorkerDispatcher = workerPlane.WorkerDispatcher(jwtSigningKey)
}
