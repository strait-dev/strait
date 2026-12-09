//go:build integration

package queue_test

import (
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/sourcegraph/conc"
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
	require.NoError(t, s.st.UpdateRunStatus(s.ctx, runID, domain.RunStateRunning, domain.RunStateQueued,
		map[string]any{"attempt": 2}))
	return runID
}

func TestRunsCancelDuringRetryBackoff(t *testing.T) {
	t.Run("RUNS-156 a run canceled while it waits for a retry ends canceled and the retry never fires", func(t *testing.T) {
		set := newLimitedRunSet(t, testutil.ID("project-runs-156"))
		canceled := set.backoffRun(t)
		kept := set.backoffRun(t)

		require.NoError(t, set.st.UpdateRunStatus(set.ctx, canceled, domain.RunStateQueued, domain.RunStateCanceled,
			map[string]any{"finished_at": time.Now(), "error": "canceled by user"}))

		promoted, err := set.q.ActivateDueRuns(set.ctx, 10)
		require.NoError(t, err)
		assert.Equal(t, int64(1), promoted, "only the run that was not canceled has a retry to promote")

		runs := set.claim(t, 10)
		require.Len(t, runs, 1, "the canceled run is not claimed")
		assert.Equal(t, kept, runs[0].ID)

		got, err := set.st.GetRun(set.ctx, canceled)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCanceled, got.Status)
		assert.Equal(t, "canceled by user", got.Error)

		_, err = testDB.Pool.Exec(set.ctx, `UPDATE strait_pgque_ready_events SET emitted_at = emitted_at - interval '1 minute'`)
		require.NoError(t, err)
		_, err = set.q.ReconcileReadyRuns(set.ctx, 100)
		require.NoError(t, err)
		assert.Empty(t, set.claim(t, 10), "the reconciler does not bring a canceled run back either")
	})
}

func TestRunsExpireRacesClaim(t *testing.T) {
	t.Run("RUNS-060 a start deadline passing as a worker claims the run leaves exactly one winner", func(t *testing.T) {
		set := newLimitedRunSet(t, testutil.ID("project-runs-060"))

		for round := range 10 {
			runID := set.enqueue(t, "")
			require.NoError(t, set.q.ForceTick(set.ctx, "http"))

			start := make(chan struct{})
			var claimed []domain.JobRun
			var claimErr, expireErr error
			var wg conc.WaitGroup
			wg.Go(func() {
				<-start
				claimed, claimErr = set.q.DequeueN(set.ctx, 1)
			})
			wg.Go(func() {
				<-start
				time.Sleep(time.Duration(round) * 3 * time.Millisecond)
				expireErr = set.st.UpdateRunStatus(set.ctx, runID, domain.RunStateQueued, domain.RunStateExpired,
					map[string]any{"finished_at": time.Now(), "error": "run expired"})
			})
			close(start)
			wg.Wait()
			require.NoError(t, claimErr, "round %d", round)

			got, err := set.st.GetRun(set.ctx, runID)
			require.NoError(t, err)
			switch {
			case len(claimed) == 1:
				require.Error(t, expireErr, "round %d: a claimed run cannot also expire", round)
				assert.NotEqual(t, domain.RunStateExpired, got.Status, "round %d", round)
			default:
				require.NoError(t, expireErr, "round %d: nothing claimed the run, so the expiry stands", round)
				assert.Equal(t, domain.RunStateExpired, got.Status, "round %d", round)
				assert.Empty(t, set.claim(t, 1), "round %d: an expired run is never claimed later", round)
			}
		}
	})
}

func TestRunsExpireAfterClaim(t *testing.T) {
	t.Run("RUNS-060 a run that a worker already claimed cannot be expired", func(t *testing.T) {
		set := newLimitedRunSet(t, testutil.ID("project-runs-060-claimed"))
		runID := set.enqueue(t, "")
		claimed := set.claim(t, 1)
		require.Len(t, claimed, 1)
		require.Equal(t, runID, claimed[0].ID)

		err := set.st.UpdateRunStatus(set.ctx, runID, domain.RunStateQueued, domain.RunStateExpired,
			map[string]any{"finished_at": time.Now(), "error": "run expired"})
		require.Error(t, err, "the claim owns the run, so the start deadline no longer applies")

		got, err := set.st.GetRun(set.ctx, runID)
		require.NoError(t, err)
		assert.NotEqual(t, domain.RunStateExpired, got.Status)
	})
}

func TestRunsDeadlinesAtClaim(t *testing.T) {
	passed := func(t *testing.T, set *limitedRunSet, column, runID string) {
		t.Helper()
		_, err := testDB.Pool.Exec(set.ctx, `UPDATE runs SET `+column+` = now() - interval '1 second' WHERE id = $1`, runID)
		require.NoError(t, err)
	}

	t.Run("RUNS-058 a run never started is not claimed past its start deadline", func(t *testing.T) {
		set := newLimitedRunSet(t, testutil.ID("project-runs-058"))
		runID := set.enqueue(t, "")
		passed(t, set, "expires_at", runID)

		assert.Empty(t, set.claim(t, 1))
	})

	t.Run("RUNS-061 a retried run past its start deadline is still claimed", func(t *testing.T) {
		set := newLimitedRunSet(t, testutil.ID("project-runs-061"))
		runID := set.backoffRun(t)
		passed(t, set, "expires_at", runID)
		_, err := set.q.ActivateDueRuns(set.ctx, 10)
		require.NoError(t, err)

		claimed := set.claim(t, 1)
		require.Len(t, claimed, 1)
		assert.Equal(t, 2, claimed[0].Attempt)
	})

	t.Run("RUNS-129 a run past its run timeout is not claimed", func(t *testing.T) {
		set := newLimitedRunSet(t, testutil.ID("project-runs-129"))
		runID := set.enqueue(t, "")
		passed(t, set, "deadline_at", runID)

		assert.Empty(t, set.claim(t, 1))
	})
}
