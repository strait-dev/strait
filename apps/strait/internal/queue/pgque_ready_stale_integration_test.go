//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPgQue_ReconcileReadyRunsReemitsARunWhoseReadyEventWasLost pins RUNS-290:
// a run whose ready marker is old and which is still queued with no claim lost
// its event (a consumer finished the batch without claiming it), so the
// reconciler sends it again once, instead of leaving it to expire.
func TestPgQue_ReconcileReadyRunsReemitsARunWhoseReadyEventWasLost(t *testing.T) {
	t.Run("RUNS-290 a queued run with a stale ready marker is re-sent once and then claimed", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		mustClean(t, ctx)
		st := mustStore(t)
		job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-lost-event-"+newID()))
		q := mustPgQueQueue(t)

		run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, Status: domain.RunStateQueued, Priority: 5}
		require.NoError(t, st.CreateRun(ctx, run))

		// The marker says an event was sent a minute ago; no event is in flight.
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO strait_pgque_ready_events (run_id, ready_generation, emitted_at)
			SELECT run_id, ready_generation, NOW() - INTERVAL '1 minute'
			FROM job_run_state WHERE run_id = $1`, run.ID)
		require.NoError(t, err)

		repaired, err := q.ReconcileReadyRuns(ctx, 10)
		require.NoError(t, err)
		assert.EqualValues(t, 1, repaired, "a stale marker with no claim must be re-sent")

		repairedAgain, err := q.ReconcileReadyRuns(ctx, 10)
		require.NoError(t, err)
		assert.EqualValues(t, 0, repairedAgain, "the re-send must refresh the marker so a waiting run is not re-sent every pass")

		require.NoError(t, q.ForceTick(ctx, "http"))
		claimed, err := q.DequeueN(ctx, 1)
		require.NoError(t, err)
		require.Len(t, claimed, 1)
		assert.Equal(t, run.ID, claimed[0].ID)
	})

	t.Run("RUNS-290 a queued run with a fresh ready marker is left alone", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		mustClean(t, ctx)
		st := mustStore(t)
		job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-fresh-event-"+newID()))
		q := mustPgQueQueue(t)

		run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, Status: domain.RunStateQueued, Priority: 5}
		require.NoError(t, st.CreateRun(ctx, run))
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO strait_pgque_ready_events (run_id, ready_generation, emitted_at)
			SELECT run_id, ready_generation, NOW() FROM job_run_state WHERE run_id = $1`, run.ID)
		require.NoError(t, err)

		repaired, err := q.ReconcileReadyRuns(ctx, 10)
		require.NoError(t, err)
		assert.EqualValues(t, 0, repaired)
	})
}
