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

// TestStartWindowBeginsWhenTheRunIsQueued pins how long a scheduled run may wait for its first
// start: its whole window, counted from the moment it is queued, however late that is.
func TestStartWindowBeginsWhenTheRunIsQueued(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	const window = 30 * time.Second
	const tolerance = 5 * time.Second

	// overdue stores a run that was due late ago and is still scheduled. Its window, counted
	// from the time it was due, is over when late is longer.
	overdue := func(t *testing.T, late time.Duration) *domain.JobRun {
		t.Helper()
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-start-window"))
		run := baseRun(job, newID())
		run.Status = domain.RunStateScheduled
		run.ScheduledAt = new(time.Now().Add(time.Hour))
		run.ExpiresAt = new(run.ScheduledAt.Add(window))
		require.NoError(t, q.CreateRun(ctx, run))
		_, err := testDB.Pool.Exec(ctx, `
			UPDATE runs SET created_at = created_at - v.by, scheduled_at = scheduled_at - v.by, expires_at = expires_at - v.by
			FROM (SELECT interval '1 hour' + make_interval(secs => $2) AS by) v WHERE id = $1`, run.ID, late.Seconds())
		require.NoError(t, err)
		return run
	}
	windowLeft := func(t *testing.T, runID string) float64 {
		t.Helper()
		var secs float64
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT extract(epoch FROM expires_at - now())::float8 FROM runs WHERE id = $1`, runID).Scan(&secs))
		return secs
	}
	expired := func(t *testing.T) []domain.JobRun {
		t.Helper()
		runs, err := q.ListExpiredRuns(ctx)
		require.NoError(t, err)
		return runs
	}
	activate := func(t *testing.T) {
		t.Helper()
		released, err := store.ActivateScheduledRuns(ctx, testDB.Pool, 10)
		require.NoError(t, err)
		require.Len(t, released, 1)
	}

	t.Run("RUNS-059 a scheduled run past its start deadline does not expire, and has its whole window once it is queued", func(t *testing.T) {
		run := overdue(t, time.Minute)
		require.Empty(t, expired(t), "a run that could not start yet does not expire")

		activate(t)

		assert.Empty(t, expired(t))
		assert.InDelta(t, window.Seconds(), windowLeft(t, run.ID), tolerance.Seconds())
	})

	t.Run("RUNS-059 a run held on its job dependencies longer than its window has all of it once it is queued", func(t *testing.T) {
		run := overdue(t, time.Minute)
		_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET state = 'waiting' WHERE id = $1`, run.ID)
		require.NoError(t, err)
		require.Empty(t, expired(t), "a run that could not start yet does not expire")

		require.NoError(t, q.UpdateRunStatus(store.WithRunNeverStarted(ctx, run.ID), run.ID,
			domain.RunStateWaiting, domain.RunStateQueued, nil))

		assert.Empty(t, expired(t))
		assert.InDelta(t, window.Seconds(), windowLeft(t, run.ID), tolerance.Seconds())
	})

	t.Run("RUNS-058 a released run that nobody starts expires after its window", func(t *testing.T) {
		run := overdue(t, time.Minute)
		activate(t)
		_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET expires_at = expires_at - make_interval(secs => $2) WHERE id = $1`,
			run.ID, window.Seconds())
		require.NoError(t, err)

		runs := expired(t)
		require.Len(t, runs, 1)
		assert.Equal(t, run.ID, runs[0].ID)
		assert.Equal(t, domain.RunStateQueued, runs[0].Status)
	})

	t.Run("RUNS-056 a run with no expiry has none after its release", func(t *testing.T) {
		run := overdue(t, time.Minute)
		_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET expires_at = NULL WHERE id = $1`, run.ID)
		require.NoError(t, err)

		activate(t)

		var expires bool
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT expires_at IS NOT NULL FROM runs WHERE id = $1`, run.ID).Scan(&expires))
		assert.False(t, expires)
	})

	t.Run("RUNS-056 a rescheduled run keeps its window after the new time", func(t *testing.T) {
		run := overdue(t, -time.Minute)
		require.NoError(t, q.RescheduleRun(ctx, scopedProject(run.ProjectID), run.ID, time.Now().Add(2*time.Hour), nil))

		assert.InDelta(t, (2*time.Hour + window).Seconds(), windowLeft(t, run.ID), tolerance.Seconds())
	})
}
