//go:build integration

package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

// A batch that waits for the admission lock of a project holds no schedule, so whoever edits one is not held up by
// it, and cannot close a circle with the trigger that holds the lock and wants the target (specs/schedule-locks,
// ScheduleLocksBrokenTrigger). What the edit changed is what the batch then finds.
func TestTRIG137_ABatchHoldsNoScheduleWhileItWaitsForAdmission(t *testing.T) {
	ctx := context.Background()
	f := newScheduleFixture(t, ctx)
	kind := domain.ScheduleTargetJob
	paused := f.create(t, ctx, kind, "paused", nil)
	f.create(t, ctx, kind, "fires", nil)
	_, err := f.pool.Exec(ctx, `UPDATE schedules SET next_fire_at = $1`, f.currentMinute(t))
	require.NoError(t, err)

	trigger, err := f.pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = trigger.Rollback(context.WithoutCancel(ctx)) })
	require.NoError(t, store.LockProjectAdmission(ctx, trigger, f.job.ProjectID))

	group := tasks.New(t)
	var fireErr error
	group.Go(func() { _, fireErr = f.leader(nil).FireDue(ctx) })
	require.Eventually(t, func() bool {
		var waiting bool
		err := f.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted)`).Scan(&waiting)
		return err == nil && waiting
	}, 10*time.Second, 10*time.Millisecond, "the batch waits for the admission lock")

	// The pause locks the job and then its schedules; the trigger locks the job after it.
	edit, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err = f.st.PauseSchedule(edit, f.scope, paused.ID, "")
	require.NoError(t, err)
	_, err = trigger.Exec(edit, `SELECT id FROM jobs WHERE id = $1 FOR UPDATE`, f.targets[kind])
	require.NoError(t, err)
	require.NoError(t, trigger.Commit(ctx))
	group.Wait()

	require.NoError(t, fireErr)
	started := f.runsOfTarget(t, ctx, kind)
	require.Len(t, started, 1, "the schedule paused in between does not fire")
	assert.Equal(t, "fires", started[0].ScheduleName)
}
