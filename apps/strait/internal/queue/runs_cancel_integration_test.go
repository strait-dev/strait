//go:build integration

package queue_test

import (
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// backoffRun enqueues a run, claims it, and moves it back to queued with a retry
// that is already due, the way the executor schedules a retry.
func (s *limitedRunSet) backoffRun(t *testing.T) string {
	t.Helper()
	runID := s.enqueue(t, "")
	claimed := s.claim(t, 1)
	require.Len(t, claimed, 1)
	require.Equal(t, runID, claimed[0].ID)

	require.NoError(t, s.st.ScheduleRetry(s.ctx, runID, time.Now().Add(-time.Second), 2))
	require.NoError(t, s.st.UpdateRunStatus(s.ctx, runID, domain.StatusExecuting, domain.StatusQueued,
		map[string]any{"attempt": 2}))
	return runID
}

func TestRunsCancelDuringRetryBackoff(t *testing.T) {
	t.Run("RUNS-156 a run canceled while it waits for a retry ends canceled and the retry never fires", func(t *testing.T) {
		set := newLimitedRunSet(t, "project-runs-156")
		canceled := set.backoffRun(t)
		kept := set.backoffRun(t)

		require.NoError(t, set.st.UpdateRunStatus(set.ctx, canceled, domain.StatusQueued, domain.StatusCanceled,
			map[string]any{"finished_at": time.Now(), "error": "canceled by user"}))

		promoted, err := set.q.ActivateDueRuns(set.ctx, 10)
		require.NoError(t, err)
		assert.Equal(t, int64(1), promoted, "only the run that was not canceled has a retry to promote")

		runs := set.claim(t, 10)
		require.Len(t, runs, 1, "the canceled run is not claimed")
		assert.Equal(t, kept, runs[0].ID)

		got, err := set.st.GetRun(set.ctx, canceled)
		require.NoError(t, err)
		assert.Equal(t, domain.StatusCanceled, got.Status)
		assert.Equal(t, "canceled by user", got.Error)

		_, err = testDB.Pool.Exec(set.ctx, `UPDATE strait_pgque_ready_events SET emitted_at = emitted_at - interval '1 minute'`)
		require.NoError(t, err)
		_, err = set.q.ReconcileReadyRuns(set.ctx, 100)
		require.NoError(t, err)
		assert.Empty(t, set.claim(t, 10), "the reconciler does not bring a canceled run back either")
	})
}
