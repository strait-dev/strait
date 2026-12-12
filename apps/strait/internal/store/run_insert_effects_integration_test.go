//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// A run insert carries only the effects the new run can have: the slot and the attempt of a run
// created running, and the child count of a run that has a parent. The runs that do not have
// them must leave those tables untouched.
func TestRuns_CreateRunWritesOnlyTheEffectsOfItsShape(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	childrenStarted := func(t *testing.T, runID string) int {
		t.Helper()
		var started int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT COALESCE((SELECT started_children FROM run_child_waits WHERE run_id = $1), 0)`, runID).Scan(&started))
		return started
	}

	t.Run("a queued run takes no slot and opens no attempt", func(t *testing.T) {
		mustClean(t, ctx)
		job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(testutil.ID("project-insert-queued"))})
		run := baseRun(job, newID())
		require.NoError(t, q.CreateRun(ctx, run))

		slots, attempts := runSlotsAndOpenAttempts(t, ctx, run.ID)
		require.Zero(t, slots)
		require.Zero(t, attempts)
		require.Zero(t, childrenStarted(t, run.ID))
	})

	t.Run("a run created running takes its slot and opens its attempt", func(t *testing.T) {
		mustClean(t, ctx)
		job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(testutil.ID("project-insert-running"))})
		run := baseRun(job, newID())
		run.Status = domain.RunStateRunning
		require.NoError(t, q.CreateRun(ctx, run))

		slots, attempts := runSlotsAndOpenAttempts(t, ctx, run.ID)
		require.Equal(t, 1, slots)
		require.Equal(t, 1, attempts)
	})

	t.Run("a run with a parent counts into the parent and one without does not", func(t *testing.T) {
		mustClean(t, ctx)
		job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(testutil.ID("project-insert-linked"))})
		parent := baseRun(job, newID())
		require.NoError(t, q.CreateRun(ctx, parent))

		child := baseRun(job, newID())
		child.ParentRunID = parent.ID
		require.NoError(t, q.CreateRun(ctx, child))
		require.Equal(t, 1, childrenStarted(t, parent.ID))

		unrelated := baseRun(job, newID())
		require.NoError(t, q.CreateRun(ctx, unrelated))
		require.Equal(t, 1, childrenStarted(t, parent.ID))
		require.Zero(t, childrenStarted(t, unrelated.ID))
	})
}
