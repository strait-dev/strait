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

// TestPgQue_RequeueOfAPromotedTimerClaimedByADeadWorker pins DUR-089: a timer
// is promoted by a ready event while its state row still says delayed, a worker
// claims it, and the worker dies before it starts. The reaper's requeue
// (executing to queued) must move that run back to queued for another attempt;
// it used to find no row, and the reaper then crashed a run with attempts left.
func TestPgQue_RequeueOfAPromotedTimerClaimedByADeadWorker(t *testing.T) {
	t.Run("DUR-089 a claimed promoted timer is requeued, not left executing or crashed", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		mustClean(t, ctx)
		st := mustStore(t)
		q := mustPgQueQueue(t)
		job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-promoted-requeue-"+newID()))
		past := time.Now().UTC().Add(-time.Minute)
		run := &domain.JobRun{
			ID:          newID(),
			JobID:       job.ID,
			ProjectID:   job.ProjectID,
			Status:      domain.RunStateScheduled,
			Attempt:     1,
			TriggeredBy: domain.TriggerManual,
			ScheduledAt: &past,
		}
		require.NoError(t, st.CreateRun(ctx, run))

		promoted, err := q.ActivateDueRuns(ctx, 10)
		require.NoError(t, err)
		require.EqualValues(t, 1, promoted)
		require.NoError(t, q.ForceTick(ctx, "http"))
		claimed, err := q.DequeueN(ctx, 1)
		require.NoError(t, err)
		require.Len(t, claimed, 1, "the promoted timer must be claimable")

		var stateStatus domain.RunStateName
		var generationBefore int64
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT status, ready_generation FROM job_run_state WHERE run_id = $1`, run.ID).Scan(&stateStatus, &generationBefore))
		require.Equal(t, domain.RunStateScheduled, stateStatus, "the state row still says delayed while the claim holds the run")

		err = st.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateQueued, map[string]any{
			"attempt":      2,
			"started_at":   nil,
			"finished_at":  nil,
			"heartbeat_at": nil,
		})
		require.NoError(t, err, "the requeue of a claimed promoted timer must not conflict")

		var readStatus domain.RunStateName
		var generationAfter int64
		var claims int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT rs.status, s.ready_generation,
			       (SELECT COUNT(*) FROM job_run_active_claims c WHERE c.run_id = s.run_id AND c.ready_generation = s.ready_generation)
			FROM job_run_state s JOIN job_run_read_state rs ON rs.run_id = s.run_id
			WHERE s.run_id = $1`, run.ID).Scan(&readStatus, &generationAfter, &claims))
		assert.Equal(t, domain.RunStateQueued, readStatus)
		assert.Greater(t, generationAfter, generationBefore, "the requeue must start a new ready generation")
		assert.Zero(t, claims, "the dead worker's claim must not hold the new generation")
	})
}
