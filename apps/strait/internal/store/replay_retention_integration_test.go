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
	"strait/internal/testutil/tasks"
)

// A project may keep dead letters longer than finished runs. The replay of a dead letter is the only
// record that it was replayed, so retention keeps the replay as long as the dead letter.
func TestReplayedDeadLetterKeepsItsReplay(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	const day = 24 * time.Hour

	finishedAgo := func(t *testing.T, id string, state domain.RunStateName, days int) {
		t.Helper()
		sweepExec(t, ctx, `UPDATE runs SET state = $2, created_at = now() - make_interval(days => $3 + 1),
			finished_at = now() - make_interval(days => $3),
			failure_reason = CASE WHEN $2 = 'dead_letter' THEN 'job_error' END WHERE id = $1`, id, string(state), days)
	}
	deadLetter := func(t *testing.T, job *domain.Job, days int) *domain.JobRun {
		t.Helper()
		run := baseRun(job, newID())
		run.Status = domain.RunStateDeadLetter
		run.FailureReason = domain.FailureReasonJobError
		require.NoError(t, q.CreateRun(ctx, run))
		finishedAgo(t, run.ID, domain.RunStateDeadLetter, days)
		return run
	}
	// retain runs one pass that keeps finished runs 30 days and dead letters deadLetterDays.
	retain := func(t *testing.T, job *domain.Job, deadLetterDays int) int64 {
		t.Helper()
		deleted, err := q.DeleteRetainedRuns(ctx, scopedProject(job.ProjectID), store.RunRetentionCutoffs{
			Finished: time.Now().Add(-30 * day), DeadLetter: time.Now().Add(-time.Duration(deadLetterDays) * day),
		}, 500)
		require.NoError(t, err)
		return deleted
	}

	t.Run("RUNS-179 a dead letter whose replay is past the retention is not replayed again", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-replay-retention"))
		original := deadLetter(t, job, 40)
		replay, err := replayInStore(ctx, q, job, original.ID)
		require.NoError(t, err)
		finishedAgo(t, replay.ID, domain.RunStateCompleted, 39)

		assert.Zero(t, retain(t, job, 90))

		assert.True(t, runExists(t, ctx, replay.ID), "the replay is kept while its original exists")
		depth, err := q.DLQDepth(ctx, job.ProjectID, job.ID)
		require.NoError(t, err)
		assert.Zero(t, depth, "the dead letter is back in the queue")
		_, err = replayInStore(ctx, q, job, original.ID)
		assert.ErrorIs(t, err, store.ErrRunAlreadyReplayed)
	})

	t.Run("RUNS-485 a chain of replays goes from its first run on, one in a pass", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-replay-chain"))
		original := deadLetter(t, job, 60)
		second, err := replayInStore(ctx, q, job, original.ID)
		require.NoError(t, err)
		finishedAgo(t, second.ID, domain.RunStateDeadLetter, 50)
		third, err := replayInStore(ctx, q, job, second.ID)
		require.NoError(t, err)
		finishedAgo(t, third.ID, domain.RunStateCompleted, 45)
		unrelated := endedRun(t, ctx, q, job, 60*day, 59*day)

		assert.EqualValues(t, 1, retain(t, job, 90))
		assert.False(t, runExists(t, ctx, unrelated.ID), "a run that replays nothing goes by its own age")

		for _, next := range []string{original.ID, second.ID, third.ID} {
			require.True(t, runExists(t, ctx, next))
			assert.EqualValues(t, 1, retain(t, job, 30))
			assert.False(t, runExists(t, ctx, next))
		}
	})

	t.Run("RUNS-256 the age of a run counts from its end and not from when it was created", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-retention-finished-at"))
		recent := endedRun(t, ctx, q, job, 100*day, 5*day)
		old := endedRun(t, ctx, q, job, 100*day, 31*day)

		assert.EqualValues(t, 1, retain(t, job, 30))
		assert.True(t, runExists(t, ctx, recent.ID))
		assert.False(t, runExists(t, ctx, old.ID))
	})
}

// The second replay starts while the first has made its run and has not committed.
func TestReplayWaitsForAReplayThatIsStillOpen(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-replay-open"))
	original := baseRun(job, newID())
	original.Status = domain.RunStateDeadLetter
	original.FailureReason = domain.FailureReasonJobError
	require.NoError(t, q.CreateRun(ctx, original))

	opened, release := make(chan struct{}), make(chan struct{})
	var firstErr, secondErr error
	wg := tasks.New(t)
	wg.Go(func() {
		replay := baseRun(job, newID())
		replay.ReplayOfRunID = original.ID
		firstErr = q.ReplayDeadLetter(ctx, scopedProject(job.ProjectID), original.ID, nil, func(txCtx context.Context, tx store.DBTX) error {
			defer func() {
				close(opened)
				<-release
			}()
			insert, err := store.PrepareRunInsert(replay)
			if err != nil {
				return err
			}
			return store.InsertRun(txCtx, tx, replay, insert)
		})
	})
	<-opened
	wg.Go(func() { _, secondErr = replayInStore(ctx, q, job, original.ID) })
	waited := assert.Eventually(t, func() bool { return lockWaiters(t, ctx) >= 1 }, 10*time.Second, 10*time.Millisecond,
		"RUNS-179 the second replay did not wait for the first")
	close(release)
	wg.Wait()

	require.True(t, waited)
	require.NoError(t, firstErr)
	require.ErrorIs(t, secondErr, store.ErrRunAlreadyReplayed)
	assert.Equal(t, 1, sweepCount(t, ctx, `SELECT count(*) FROM runs WHERE replay_of_run_id = $1`, original.ID))
}
