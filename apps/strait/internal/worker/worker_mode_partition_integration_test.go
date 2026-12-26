//go:build integration

package worker_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"
)

func TestWorkerModePartitionedExecutorClaimsItsProjectsWorkerRuns(t *testing.T) {
	t.Run("WRK-166 claims worker-mode runs of its partitions and no other project's", func(t *testing.T) {
		ctx := context.Background()
		env := mustEnv(t)
		mustCleanEnv(t, ctx)

		st := store.New(env.DB.Pool)
		q := newWorkerQueue(t, env)

		enqueue := func(projectID string) *domain.JobRun {
			job := mustCreateWorkerModeJob(t, ctx, st, projectID)
			run := &domain.JobRun{
				ID:            newID(),
				JobID:         job.ID,
				ProjectID:     job.ProjectID,
				ExecutionMode: domain.ExecutionModeWorker,
				QueueName:     "default",
			}
			require.NoError(t, q.Enqueue(ctx, run))
			return run
		}
		// The foreign run is enqueued first, so a claim that ignored the
		// partitions would take it before the partition's own run.
		foreign := enqueue(testutil.ID("project-wrk-166-foreign"))
		own := enqueue(testutil.ID("project-wrk-166-own"))

		dispatcher := &successfulWorkerDispatcher{}
		pool := worker.NewPool(2)
		exec := worker.NewExecutor(worker.ExecutorConfig{
			Pool:                pool,
			Queue:               q,
			Store:               st,
			TxPool:              env.DB.Pool,
			HTTPClient:          loopbackHTTPClient(),
			PollInterval:        50 * time.Millisecond,
			HeartbeatInterval:   50 * time.Millisecond,
			WebhookMaxAttempts:  1,
			MaxDequeueBatchSize: 2,
			Partitions:          []string{own.ProjectID},
			QueueSnapshotter: staticQueueSnapshotter{queues: []domain.WorkerQueueRef{
				{ProjectID: foreign.ProjectID, QueueName: "default"},
				{ProjectID: own.ProjectID, QueueName: "default"},
			}},
			WorkerDispatcher: dispatcher,
		})
		t.Cleanup(func() {
			exec.CloseCache()
			_ = pool.Shutdown(context.Background())
		})

		execCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		go exec.Run(execCtx)

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			got, err := st.GetRun(ctx, own.ID)
			require.NoError(c, err)
			assert.Equal(c, domain.RunStateCompleted, got.Status)
		}, 10*time.Second, 50*time.Millisecond)

		got, err := st.GetRun(ctx, foreign.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, got.Status)
		assert.Equal(t, int32(1), dispatcher.calls.Load())
	})
}
