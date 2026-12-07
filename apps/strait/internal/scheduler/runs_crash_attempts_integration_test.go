//go:build integration

package scheduler_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A holder that is lost spends an attempt, so a run that crashes every time it
// is executed ends instead of being requeued forever.
func TestIntegration_RunThatCrashesEveryAttemptEnds(t *testing.T) {
	t.Run("DUR-061 RUNS-269 a run that loses its heartbeat on every attempt ends dead_letter with reason crash", func(t *testing.T) {
		ctx := context.Background()
		st := intTestStore(t)
		intTestClean(t, ctx)
		q := intTestQueue(t)
		pool := getTestDB(t).Pool

		const maxAttempts = 3
		job := intCreateJob(t, ctx, st, testutil.ID("proj-dur-061"), func(j *domain.Job) {
			j.MaxAttempts = maxAttempts
		})
		run := &domain.JobRun{ID: intNewID(), JobID: job.ID, ProjectID: job.ProjectID}
		require.NoError(t, q.Enqueue(ctx, run))
		reaper := scheduler.NewReaper(st, time.Second, 5*time.Minute, 30*24*time.Hour, 90*24*time.Hour, false, nil)

		// releaseRetry makes a retry time pass and sends its ready event.
		releaseRetry := func() {
			_, err := pool.Exec(ctx,
				`UPDATE runs SET next_retry_at = now() - interval '1 second' WHERE id = $1 AND next_retry_at IS NOT NULL`,
				run.ID)
			require.NoError(t, err)
			_, err = q.ActivateDueRuns(ctx, 100)
			require.NoError(t, err)
		}

		for attempt := 1; attempt <= maxAttempts; attempt++ {
			claimed := intClaimRuns(t, ctx, q, 1)
			require.Len(t, claimed, 1, "attempt %d", attempt)
			require.Equal(t, attempt, claimed[0].Attempt)
			intAgeAttempt(t, ctx, run.ID, time.Now().Add(-10*time.Minute))
			reaper.ReapOnce(ctx)
			if attempt < maxAttempts {
				releaseRetry()
			}
		}

		got, err := st.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateDeadLetter, got.Status)
		assert.Equal(t, domain.FailureReasonCrash, got.FailureReason)
		assert.Equal(t, maxAttempts, got.Attempt)
		assert.NotNil(t, got.FinishedAt)

		reaper.ReapOnce(ctx)
		releaseRetry()
		require.NoError(t, q.ForceTick(ctx, "http"))
		again, err := q.DequeueN(ctx, 10)
		require.NoError(t, err)
		assert.Empty(t, again, "the run is not executed again")

		var attempts int
		require.NoError(t, pool.QueryRow(ctx,
			`SELECT count(*) FROM run_attempts WHERE run_id = $1`, run.ID).Scan(&attempts))
		assert.Equal(t, maxAttempts, attempts)
	})
}
