//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRunDueTimesFollowTheDatabaseClock pins DUR-Q1 for the times a run is
// judged by: a retry time and an expiry stamped by a process whose clock is an
// hour behind the database sit at the database clock plus their delay, not an
// hour in the past. The tests set the process clock to one hour behind and the
// delays are far enough from the tolerance that a process clock reading shows.
func TestRunDueTimesFollowTheDatabaseClock(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	const (
		retryDelay = 30 * time.Second
		ttl        = 10 * time.Minute
		tolerance  = 5 * time.Second
	)
	behind := func() time.Time { return time.Now().Add(-time.Hour).Round(0) }
	store.UseProcessClockForTest(t, behind)

	// fromDatabaseNow is how far the column sits from the database clock.
	fromDatabaseNow := func(t *testing.T, runID, column string) time.Duration {
		t.Helper()
		var secs float64
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT EXTRACT(EPOCH FROM (`+column+` - now()))::float8 FROM runs WHERE id = $1`, runID).Scan(&secs))
		return time.Duration(secs * float64(time.Second))
	}

	t.Run("DUR-095 a retry time set by one move is the database clock plus its delay", func(t *testing.T) {
		mustClean(t, ctx)
		run, _ := batchRun(t, ctx, q, testutil.ID("project-clock-single"))

		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateQueued, map[string]any{
			"attempt": 2, "started_at": nil, "finished_at": nil, "error": "retry",
			"next_retry_at": behind().Add(retryDelay),
		}))

		assert.InDelta(t, retryDelay.Seconds(), fromDatabaseNow(t, run.ID, "next_retry_at").Seconds(), tolerance.Seconds())
	})

	t.Run("DUR-095 a retry time set by a batch of moves is the database clock plus its delay", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-clock-batch")
		first, firstClaim := batchRun(t, ctx, q, project)
		second, secondClaim := batchRun(t, ctx, q, project)
		requeue := func(run *domain.JobRun, claim int64, at any) store.RunMove {
			return store.RunMove{
				RunID: run.ID, From: domain.RunStateRunning, To: domain.RunStateQueued, Claim: claim,
				Fields: map[string]any{"attempt": 2, "started_at": nil, "finished_at": nil, "error": "retry", "next_retry_at": at},
			}
		}
		pointer := behind().Add(2 * retryDelay)

		results, err := q.MoveRuns(ctx, []store.RunMove{
			requeue(first, firstClaim, behind().Add(retryDelay)),
			requeue(second, secondClaim, &pointer),
		})
		require.NoError(t, err)
		require.NoError(t, results[0])
		require.NoError(t, results[1])

		assert.InDelta(t, retryDelay.Seconds(), fromDatabaseNow(t, first.ID, "next_retry_at").Seconds(), tolerance.Seconds())
		assert.InDelta(t, (2 * retryDelay).Seconds(), fromDatabaseNow(t, second.ID, "next_retry_at").Seconds(), tolerance.Seconds())
	})

	t.Run("DUR-095 a move that clears the retry time clears it", func(t *testing.T) {
		mustClean(t, ctx)
		run, claim := batchRun(t, ctx, q, testutil.ID("project-clock-clear"))
		results, err := q.MoveRuns(ctx, []store.RunMove{{
			RunID: run.ID, From: domain.RunStateRunning, To: domain.RunStateWaiting, Claim: claim,
			Fields: map[string]any{"next_retry_at": nil},
		}})
		require.NoError(t, err)
		require.NoError(t, results[0])

		var set bool
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT next_retry_at IS NOT NULL FROM runs WHERE id = $1`, run.ID).Scan(&set))
		assert.False(t, set)
	})

	t.Run("DUR-095 a run made now expires its time to live after the database clock", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-clock-expiry"))
		run := baseRun(job, newID())
		expires, retry := behind().Add(ttl), behind().Add(retryDelay)
		run.ExpiresAt, run.NextRetryAt = &expires, &retry

		require.NoError(t, q.CreateRun(ctx, run))

		assert.InDelta(t, ttl.Seconds(), fromDatabaseNow(t, run.ID, "expires_at").Seconds(), tolerance.Seconds())
		assert.InDelta(t, retryDelay.Seconds(), fromDatabaseNow(t, run.ID, "next_retry_at").Seconds(), tolerance.Seconds())
	})

	t.Run("DUR-095 a run scheduled ahead expires its time to live after its scheduled time", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-clock-scheduled"))
		run := baseRun(job, newID())
		scheduled := time.Now().Add(time.Hour)
		expires := scheduled.Add(ttl)
		run.ScheduledAt, run.ExpiresAt = &scheduled, &expires

		require.NoError(t, q.CreateRun(ctx, run))

		assert.InDelta(t, (time.Hour + ttl).Seconds(), fromDatabaseNow(t, run.ID, "expires_at").Seconds(), tolerance.Seconds())
	})

	t.Run("DUR-095 a run with no expiry has none", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-clock-none"))
		run := baseRun(job, newID())

		require.NoError(t, q.CreateRun(ctx, run))

		var expires, retry bool
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT expires_at IS NOT NULL, next_retry_at IS NOT NULL FROM runs WHERE id = $1`, run.ID).Scan(&expires, &retry))
		assert.False(t, expires)
		assert.False(t, retry)
	})
}
