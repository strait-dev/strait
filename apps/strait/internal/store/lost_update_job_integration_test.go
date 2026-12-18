//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// An edit of a job writes every column from the copy it read. Anything that changed the job after
// that read must make the edit conflict, or the edit silently puts the old value back.
func TestUpdateJob_EditFromAnOldReadDoesNotUndoANewerChange(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	projectID := testutil.ID("project-lost-job-update")
	scope := scopedProject(projectID)

	created := baseJob(newID(), projectID)
	created.Enabled = true
	require.NoError(t, q.CreateJob(ctx, created))

	t.Run("a batch disable between the read and the write of an edit stands", func(t *testing.T) {
		stale, err := q.GetJobScoped(ctx, scope, created.ID)
		require.NoError(t, err)
		disabled, err := q.BatchUpdateJobsEnabled(ctx, scope, []string{stale.ID}, false)
		require.NoError(t, err)
		require.EqualValues(t, 1, disabled)

		stale.Description = "edited"
		if err := q.UpdateJob(ctx, scope, stale); err != nil {
			require.ErrorIs(t, err, store.ErrJobVersionConflict)
		}
		job, err := q.GetJobScoped(ctx, scope, stale.ID)
		require.NoError(t, err)
		assert.False(t, job.Enabled, "the edit turned the disabled job back on")
	})
}
