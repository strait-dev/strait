package main

import (
	"log/slog"

	"strait/internal/config"
	"strait/internal/dispatch"
	"strait/internal/worker"
	"strait/internal/workflows"
)

// setWorkflowEngine lets the executor call the workflow runs it claims, over HTTP and, through workers, on the
// workers that serve their workflow and code version. Without a run token key no call can be signed for its
// saves, and claimed workflow runs are left to their lease.
func setWorkflowEngine(exec *worker.Executor, cfg *config.Config, db workflows.CallStore, calls dispatch.WorkflowWorkers, limits *workflows.LimitsCache,
) {
	engine, err := workflows.NewEngine(db, workflows.EngineConfig{
		RunTokenKey: cfg.JWTSigningKey, AllowPrivateEndpoints: cfg.AllowPrivateEndpoints, RequireTLS: cfg.EndpointRequireTLS,
		Workers: calls, Limits: limits,
	})
	if err != nil {
		slog.Warn("workflow calls are off", "error", err)
		return
	}
	exec.SetWorkflowCaller(engine)
}

// workflowWorkersOf is the dispatcher of worker-mode runs as the workflow engine sends through it, nil when the
// executor has none.
func workflowWorkersOf(dispatcher worker.WorkerRunDispatcher) dispatch.WorkflowWorkers {
	calls, _ := dispatcher.(dispatch.WorkflowWorkers)
	return calls
}
