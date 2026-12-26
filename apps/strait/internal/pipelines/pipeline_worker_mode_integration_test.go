//go:build integration

package pipelines_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// A job that runs on workers keeps its execution mode and its queue when a pipeline starts it,
// so a worker of that queue claims the run. A run that took the HTTP defaults would sit on the
// HTTP route of a job that has no endpoint to call.
func TestConform_PipelineJobRunKeepsWorkerModeAndQueue(t *testing.T) {
	ctx := context.Background()

	t.Run("a worker mode job in a pipeline reaches a worker of its queue", func(t *testing.T) {
		s := newTimerStack(t)
		const queueName = "pipeline-workers"
		_, err := s.db.Pool.Exec(ctx, `UPDATE jobs SET dispatch_mode = 'worker', queue_name = $2 WHERE id = $1`, s.jobID, queueName)
		require.NoError(t, err)

		run := s.run(t, domain.PipelineStep{StepRef: "work", StepType: domain.PipelineStepTypeJob})
		step := s.step(t, run.ID, "work")
		require.NotEmpty(t, step.JobRunID)

		var mode, queued string
		require.NoError(t, s.db.Pool.QueryRow(ctx,
			`SELECT dispatch_mode, queue_name FROM runs WHERE id = $1`, step.JobRunID).Scan(&mode, &queued))
		assert.Equal(t, "worker", mode)
		assert.Equal(t, queueName, queued)

		var claimed []domain.JobRun
		require.Eventually(t, func() bool {
			var claimErr error
			claimed, claimErr = s.queue.DequeueNForWorkerQueues(ctx, 1,
				[]domain.WorkerQueueRef{{ProjectID: s.project, QueueName: queueName}})
			return claimErr == nil && len(claimed) == 1
		}, 15*time.Second, 200*time.Millisecond, "no worker of the queue claimed the step's run")
		assert.Equal(t, step.JobRunID, claimed[0].ID)
	})

	t.Run("an http job in a pipeline stays on the http route", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, domain.PipelineStep{StepRef: "call", StepType: domain.PipelineStepTypeJob})
		step := s.step(t, run.ID, "call")

		var mode string
		require.NoError(t, s.db.Pool.QueryRow(ctx, `SELECT dispatch_mode FROM runs WHERE id = $1`, step.JobRunID).Scan(&mode))
		assert.Equal(t, "http", mode)
	})
}
