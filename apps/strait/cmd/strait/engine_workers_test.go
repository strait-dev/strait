package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/config"
	"strait/internal/scheduler"
	"strait/internal/worker"
)

func TestEngineWorkers(t *testing.T) {
	t.Parallel()

	t.Run("WRK-124 an engine leaves worker-mode runs alone until gateways deliver tasks", func(t *testing.T) {
		t.Parallel()
		if gatewaysDeliver {
			t.Skip("gateways deliver tasks, so an engine sends to them")
		}
		var cfg worker.ExecutorConfig
		applyGatewaysToExecutorConfig(&cfg, workerRuntimeDeps{})()
		assert.Nil(t, cfg.WorkerDispatcher)
		assert.Nil(t, cfg.QueueSnapshotter)
	})

	t.Run("WRK-124 one engine at a time finalizes late worker results", func(t *testing.T) {
		t.Parallel()
		late := &lateResultFinalizer{}
		job := newLateResultsJob(workerRuntimeDeps{
			config:      &config.Config{WorkerDisconnectSweepInterval: 7 * time.Second},
			lateResults: late,
		})
		assert.Equal(t, 7*time.Second, job.Interval)
		assert.Equal(t, scheduler.LateResultsLockID, job.LockID)
		assert.Nil(t, late.get(), "a pass before the executor exists finalizes nothing")
		exec := &worker.Executor{}
		late.set(exec)
		assert.Same(t, exec, late.get())
		(*lateResultFinalizer)(nil).set(exec)
	})
}
