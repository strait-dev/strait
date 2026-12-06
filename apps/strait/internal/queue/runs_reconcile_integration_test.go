//go:build integration

package queue_test

import (
	"testing"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRunsReconcileRestoresALostStartMessage(t *testing.T) {
	t.Run("RUNS-271 a queued run whose start message was never sent is re-sent by the reconciler and starts once", func(t *testing.T) {
		set := newLimitedRunSet(t, testutil.ID("project-runs-271"))

		// The run row is stored but the process stopped before it sent the ready event.
		run := &domain.JobRun{ID: newID(), JobID: set.job.ID, ProjectID: set.job.ProjectID}
		require.NoError(t, queue.NewPostgresRunWriter(testDB.Pool).Enqueue(set.ctx, run))

		var markers int
		require.NoError(t, testDB.Pool.QueryRow(set.ctx,
			`SELECT count(*) FROM strait_pgque_ready_events WHERE run_id = $1`, run.ID).Scan(&markers))
		require.Zero(t, markers, "no start message was recorded for the run")
		assert.Empty(t, set.claim(t, 5), "without a message nothing starts the run")

		repaired, err := set.q.ReconcileReadyRuns(set.ctx, 100)
		require.NoError(t, err)
		assert.EqualValues(t, 1, repaired, "the reconciler re-sends the start message")

		started := set.claim(t, 5)
		require.Len(t, started, 1, "the run starts")
		assert.Equal(t, run.ID, started[0].ID)

		again, err := set.q.ReconcileReadyRuns(set.ctx, 100)
		require.NoError(t, err)
		assert.Zero(t, again, "a run that already started is not re-sent")
		assert.Empty(t, set.claim(t, 5), "the run starts once")
	})
}
