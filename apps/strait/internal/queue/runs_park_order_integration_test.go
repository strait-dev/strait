//go:build integration

package queue_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Two transactions each free a slot of two jobs, one statement at a time and in
// opposite orders. Neither may wait for the other's park lock while holding the
// one the other wants; a release passed over for that is the reconciler's.
func TestRunsSlotsOfTwoJobsFreedInOppositeOrders(t *testing.T) {
	low := newLimitedRunSet(t, testutil.ID("park-order"))
	ctx := low.ctx
	high := &limitedRunSet{ctx: ctx, q: low.q, st: low.st, job: mustCreateJob(t, ctx, low.st, low.job.ProjectID)}
	if high.job.ID < low.job.ID {
		low.job, high.job = high.job, low.job
	}
	for _, set := range []*limitedRunSet{low, high} {
		set.setLimits(t, 2, 0)
		for range 4 {
			set.enqueue(t, "")
		}
	}
	running := lo.GroupBy(low.claimAll(t), func(run domain.JobRun) string { return run.JobID })
	require.Len(t, running[low.job.ID], 2)
	require.Len(t, running[high.job.ID], 2)

	begin := func() pgx.Tx {
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(ctx)) })
		return tx
	}
	finish := func(tx pgx.Tx, run domain.JobRun) error {
		return store.New(tx).UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
			map[string]any{"finished_at": time.Now()})
	}
	up, down := begin(), begin()
	require.NoError(t, finish(up, running[low.job.ID][0]))
	require.NoError(t, finish(down, running[high.job.ID][0]))

	var upErr error
	var wg conc.WaitGroup
	wg.Go(func() { upErr = finish(up, running[high.job.ID][1]) })
	require.Eventually(t, func() bool {
		var waiting bool
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			               WHERE datname = current_database() AND wait_event = 'advisory')`).Scan(&waiting))
		return waiting
	}, 10*time.Second, 10*time.Millisecond, "the first transaction did not wait for the second")
	downErr := finish(down, running[low.job.ID][1])
	downCommit := down.Commit(ctx)
	wg.Wait()
	require.NoError(t, errors.Join(upErr, downErr, downCommit), "RUNS-185 neither transaction is a deadlock victim")
	require.NoError(t, up.Commit(ctx))

	waiting, _ := low.parkedRuns(t)
	assert.Len(t, waiting, 1, "the release out of order was passed over, not waited for")
	released, err := low.q.ReleaseParkedRuns(ctx, 100)
	require.NoError(t, err)
	assert.EqualValues(t, 1, released)
	assert.Len(t, low.claimAll(t), 4, "RUNS-185 every freed slot is taken by a parked run")
}

// A release that meets a parked row a claim is deleting waits for the claim to
// commit and then finds the row gone. It does not skip rows by their locks.
func TestRunsReleaseWaitsForAClaimDeletingAParkedRow(t *testing.T) {
	set, running, parked := parkBehindOneSlot(t, "park-delete", 0, 0)
	ctx := set.ctx
	require.Len(t, parked, 2)

	claim, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = claim.Rollback(context.WithoutCancel(ctx)) }()
	_, err = claim.Exec(ctx, `DELETE FROM run_parked WHERE run_id = $1`, parked[0])
	require.NoError(t, err)

	var finishErr error
	var wg conc.WaitGroup
	wg.Go(func() {
		finishErr = set.st.UpdateRunStatus(ctx, running, domain.RunStateRunning, domain.RunStateCompleted,
			map[string]any{"finished_at": time.Now()})
	})
	require.Eventually(t, func() bool {
		var waiting bool
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			               WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waiting))
		return waiting
	}, 10*time.Second, 10*time.Millisecond, "RUNS-185 the release did not wait for the claim")
	require.NoError(t, claim.Commit(ctx))
	wg.Wait()
	require.NoError(t, finishErr)

	waiting, released := set.parkedRuns(t)
	assert.Equal(t, []string{parked[1]}, waiting, "RUNS-185 the run the claim took is not released again")
	assert.Empty(t, released)

	sent, err := set.q.ReleaseParkedRuns(ctx, 100)
	require.NoError(t, err)
	assert.EqualValues(t, 1, sent, "the reconciler gives the freed slot to the next run")
}
