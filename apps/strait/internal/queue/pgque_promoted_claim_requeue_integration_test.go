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

// TestPgQue_RequeueOfAPromotedTimerClaimedByADeadWorker pins DUR-089: a timer is
// promoted, a worker claims it, and the worker dies before it starts. The
// reaper's requeue (running to queued) must move that run back to queued for
// another attempt instead of crashing a run with attempts left.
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
			`SELECT state, ready_generation FROM runs WHERE id = $1`, run.ID).Scan(&stateStatus, &generationBefore))
		require.Equal(t, domain.RunStateRunning, stateStatus)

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
			SELECT r.state, r.ready_generation,
			       (SELECT count(*) FROM run_slots s WHERE s.run_id = r.id)
			FROM runs r
			WHERE r.id = $1`, run.ID).Scan(&readStatus, &generationAfter, &claims))
		assert.Equal(t, domain.RunStateQueued, readStatus)
		assert.Greater(t, generationAfter, generationBefore, "the requeue must start a new ready generation")
		assert.Zero(t, claims, "the dead worker's claim must not hold the new generation")
	})
}
