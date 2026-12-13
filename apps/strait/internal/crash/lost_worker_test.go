//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestLostWorkerRunEnds loses a connected worker's run mid-call. Runs have no
// abandoned state: as concepts/runs.mdx describes, the run is retried while it
// has attempts left and then ends dead_letter with the failure reason crash.
func TestLostWorkerRunEnds(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
	defer cancel()
	g := startGatewayStack(ctx, t, GatewayProcesses, 2)

	type ended struct {
		state   domain.RunStateName
		attempt int
		reason  domain.FailureReason
	}
	end := func(t *testing.T, runID string) ended {
		t.Helper()
		wctx, wcancel := context.WithTimeout(ctx, recoveryBound)
		defer wcancel()
		_, err := g.WaitRunStatus(wctx, runID, isTerminal)
		require.NoError(t, err)
		var got ended
		require.NoError(t, g.DB.QueryRow(ctx, `SELECT state, attempt, failure_reason FROM runs WHERE id = $1`, runID).
			Scan(&got.state, &got.attempt, &got.reason))
		return got
	}
	job := func(t *testing.T, name string, attempts int) string {
		t.Helper()
		jobID, err := g.CreateJobWith(ctx, JobSpec{Name: name, MaxAttempts: attempts, TimeoutSecs: 60}, JobOptions{
			Fields: map[string]any{"execution_mode": "worker", "queue_name": workerQueue},
		})
		require.NoError(t, err)
		return jobID
	}
	stays := func(c *WorkerClientConfig) { c.NoReconnect = true }

	t.Run("DUR-378 a killed worker's run is retried and then dead-lettered as a crash", func(t *testing.T) {
		jobID := job(t, "lost-twice", 2)
		first := g.worker(ctx, t, "first", g.addrs[:1], stays)
		first.Hold()
		runID, err := g.TriggerRun(ctx, jobID, "lost-twice-1")
		require.NoError(t, err)
		_, err = first.WaitTasks(ctx, 1)
		require.NoError(t, err)

		second := g.worker(ctx, t, "second", g.addrs[:1], stays)
		second.Hold()
		first.Kill()
		wctx, wcancel := context.WithTimeout(ctx, recoveryBound)
		defer wcancel()
		redone, err := second.WaitTasks(wctx, 1)
		require.NoError(t, err, "the run was not retried on another worker")
		assert.Equal(t, runID, redone[0].RunID)
		assert.EqualValues(t, 2, redone[0].Attempt)
		second.Kill()

		assert.Equal(t, ended{domain.RunStateDeadLetter, 2, domain.FailureReasonCrash}, end(t, runID))
	})

	t.Run("DUR-379 a run its worker reports abandoned on the last attempt is dead-lettered as a crash", func(t *testing.T) {
		jobID := job(t, "reported-abandoned", 1)
		// The gateway dies with the stream, so nothing closes the task before the
		// worker reports it to the other gateway.
		worker := g.worker(ctx, t, "reporter", g.addrs, nil)
		worker.Hold()
		runID, err := g.TriggerRun(ctx, jobID, "reported-abandoned-1")
		require.NoError(t, err)
		_, err = worker.WaitTasks(ctx, 1)
		require.NoError(t, err)

		require.NoError(t, g.Process("gateway-1").Kill())
		wctx, wcancel := context.WithTimeout(ctx, recoveryBound)
		defer wcancel()
		require.NoError(t, worker.WaitStreams(wctx, 2), "the worker did not reconnect to the other gateway")

		assert.Equal(t, ended{domain.RunStateDeadLetter, 1, domain.FailureReasonCrash}, end(t, runID))
		tasks := worker.Tasks()
		require.Len(t, tasks, 1, "a run on its last attempt was assigned again")
		assert.True(t, tasks[0].Abandoned, "the worker did not report the task abandoned")
	})
}
