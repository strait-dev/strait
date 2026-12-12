//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

func retriesTimer(t *testing.T, ctx context.Context, runID string) *time.Time {
	t.Helper()
	var at *time.Time
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT next_retry_at FROM runs WHERE id = $1`, runID).Scan(&at))
	return at
}

func retriesRowVersion(t *testing.T, ctx context.Context, runID string) string {
	t.Helper()
	var xmin string
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT xmin::text FROM runs WHERE id = $1`, runID).Scan(&xmin))
	return xmin
}

func TestRunRetryTimer(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	t.Run("a passed retry time makes a queued run ready until it is cleared", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("retry-ready"))
		run := mustCreateRun(t, ctx, q, job)

		require.NoError(t, q.ScheduleRetry(ctx, run.ID, time.Now().UTC().Add(-time.Second), 2))
		ready, err := q.ReadyRetries(ctx, 100)
		require.NoError(t, err)
		assert.Equal(t, []string{run.ID}, ready)

		require.NoError(t, q.ClearRetry(ctx, run.ID))
		ready, err = q.ReadyRetries(ctx, 100)
		require.NoError(t, err)
		assert.Empty(t, ready)
		assert.Nil(t, retriesTimer(t, ctx, run.ID))
	})

	t.Run("a future retry time is pending and not ready", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("retry-future"))
		run := mustCreateRun(t, ctx, q, job)

		require.NoError(t, q.ScheduleRetry(ctx, run.ID, time.Now().UTC().Add(time.Hour), 1))

		ready, err := q.ReadyRetries(ctx, 100)
		require.NoError(t, err)
		assert.Empty(t, ready)
		pending, err := q.CountPendingRetries(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, pending)
	})

	t.Run("repeating a schedule writes nothing", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("retry-repeat"))
		run := mustCreateRun(t, ctx, q, job)
		at := time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond)

		require.NoError(t, q.ScheduleRetry(ctx, run.ID, at, 1))
		version := retriesRowVersion(t, ctx, run.ID)
		require.NoError(t, q.ScheduleRetry(ctx, run.ID, at, 1))

		assert.Equal(t, version, retriesRowVersion(t, ctx, run.ID))
		require.NotNil(t, retriesTimer(t, ctx, run.ID))
		assert.True(t, retriesTimer(t, ctx, run.ID).Equal(at))
	})

	t.Run("R3 a caller behind the run's attempt or claim changes nothing", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("retry-stale"))
		run := mustCreateRun(t, ctx, q, job)
		_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET attempt = 3, ready_generation = 5 WHERE id = $1`, run.ID)
		require.NoError(t, err)
		at := time.Now().UTC().Add(time.Hour)

		require.NoError(t, q.ScheduleRetry(ctx, run.ID, at, 1))
		assert.Nil(t, retriesTimer(t, ctx, run.ID), "an old attempt sets no timer")

		require.NoError(t, q.ScheduleRetry(store.WithRunClaim(ctx, run.ID, 4), run.ID, at, 3))
		assert.Nil(t, retriesTimer(t, ctx, run.ID), "a lost claim sets no timer")

		require.NoError(t, q.ScheduleRetry(store.WithRunClaim(ctx, run.ID, 5), run.ID, at, 3))
		assert.NotNil(t, retriesTimer(t, ctx, run.ID))
	})

	t.Run("ready retries come back oldest first", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("retry-order"))
		base := time.Now().UTC().Add(-10 * time.Second)
		want := make([]string, 0, 3)
		for i := range 3 {
			run := mustCreateRun(t, ctx, q, job)
			require.NoError(t, q.ScheduleRetry(ctx, run.ID, base.Add(time.Duration(i)*time.Second), 1))
			want = append(want, run.ID)
		}

		ready, err := q.ReadyRetries(ctx, 100)
		require.NoError(t, err)
		assert.Equal(t, want, ready)
	})

	t.Run("a run that does not exist is a no-op", func(t *testing.T) {
		mustClean(t, ctx)
		runID := testutil.ID("retry-missing")

		require.NoError(t, q.ScheduleRetry(ctx, runID, time.Now().UTC(), 1))
		require.NoError(t, q.ClearRetry(ctx, runID))

		pending, err := q.CountPendingRetries(ctx)
		require.NoError(t, err)
		assert.Zero(t, pending)
	})
}
