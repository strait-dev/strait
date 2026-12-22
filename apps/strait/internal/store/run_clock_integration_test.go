//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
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
		requeue := func(run *domain.JobRun, claim int64, at time.Time) store.RunMove {
			return store.RunMove{
				RunID: run.ID, From: domain.RunStateRunning, To: domain.RunStateQueued, Claim: claim,
				Fields: store.RunFields{Attempt: store.WriteValue(2), StartedAt: store.ClearTime(), FinishedAt: store.ClearTime(), Error: store.WriteValue("retry"), NextRetryAt: store.WriteTime(at)},
			}
		}
		results, err := q.MoveRuns(ctx, []store.RunMove{
			requeue(first, firstClaim, behind().Add(retryDelay)),
			requeue(second, secondClaim, behind().Add(2*retryDelay)),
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
			Fields: store.RunFields{NextRetryAt: store.ClearTime()},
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

// TestRunStateFollowsTheDatabaseClock pins DUR-095 for the state a run is
// created in: a run is scheduled when its scheduled time is ahead of the
// database clock, and queued when it is not, whatever the clock of the process
// that makes the run says.
func TestRunStateFollowsTheDatabaseClock(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	const skew = time.Hour

	for name, tc := range map[string]struct {
		processSkew time.Duration
		status      domain.RunStateName
		scheduled   *time.Duration
		want        domain.RunStateName
		queuedAt    bool
	}{
		"DUR-095 a due run is queued when the process clock is an hour behind": {
			processSkew: -skew, scheduled: new(-2 * time.Second), want: domain.RunStateQueued, queuedAt: true,
		},
		"DUR-095 a run scheduled ahead is scheduled when the process clock is an hour ahead": {
			processSkew: skew, scheduled: new(30 * time.Minute), want: domain.RunStateScheduled,
		},
		"DUR-095 a run asked to be queued follows the schedule, not the process clock": {
			processSkew: skew, status: domain.RunStateQueued, scheduled: new(30 * time.Minute), want: domain.RunStateScheduled,
		},
		"DUR-095 a run with no scheduled time is queued when the process clock is behind": {
			processSkew: -skew, want: domain.RunStateQueued, queuedAt: true,
		},
		"DUR-095 a run with no scheduled time is queued when the process clock is ahead": {
			processSkew: skew, want: domain.RunStateQueued, queuedAt: true,
		},
		"DUR-095 a state the caller names is kept": {
			processSkew: skew, status: domain.RunStateScheduled, scheduled: new(-time.Minute), want: domain.RunStateScheduled,
		},
	} {
		t.Run(name, func(t *testing.T) {
			mustClean(t, ctx)
			skewed := tc.processSkew
			store.UseProcessClockForTest(t, func() time.Time { return time.Now().Add(skewed).Round(0) })
			job := mustCreateJob(t, ctx, q, testutil.ID("project-clock-state"))
			run := baseRun(job, newID())
			run.Status = tc.status
			if tc.scheduled != nil {
				run.ScheduledAt = new(time.Now().Add(*tc.scheduled))
			}

			require.NoError(t, q.CreateRun(ctx, run))

			var state domain.RunStateName
			var queued bool
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT state, queued_at IS NOT NULL FROM runs WHERE id = $1`, run.ID).Scan(&state, &queued))
			assert.Equal(t, tc.want, state, "stored state")
			assert.Equal(t, tc.want, run.Status, "state the caller reads")
			assert.Equal(t, tc.queuedAt, queued, "queued_at set")
		})
	}
}
