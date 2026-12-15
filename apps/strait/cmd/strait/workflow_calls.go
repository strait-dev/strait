package main

import (
	"log/slog"

	"strait/internal/config"
	"strait/internal/store"
	"strait/internal/worker"
	"strait/internal/workflows"
)

// setWorkflowEngine lets the executor call the workflow runs it claims. Without a run token key no call can be
// signed for its saves, and claimed workflow runs are left to their lease.
func setWorkflowEngine(exec *worker.Executor, cfg *config.Config, queries *store.Queries) {
	engine, err := workflows.NewEngine(queries, workflows.EngineConfig{
		RunTokenKey: cfg.JWTSigningKey, AllowPrivateEndpoints: cfg.AllowPrivateEndpoints,
	})
	if err != nil {
		slog.Warn("workflow calls are off", "error", err)
		return
	}
	exec.SetWorkflowCaller(engine)
}
