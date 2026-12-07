//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Integration tests for soft-delete retention through runs.visible_until.
// These tests complement the existing TestDeleteRunsByOrgOlderThan which
// already asserts RowsAffected — they additionally verify that the rows
// physically remain in the table (masked, not deleted).

func TestMaskRunsByOrgOlderThan_RowsPhysicallyRemain(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	orgID := "org-mask-phys-" + newID()
	projectID := testutil.ID("proj-mask-phys-" + newID())
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{ID: projectID,

		OrgID: orgID, Name: "P",
	}))

	job := baseJob(newID(), projectID)
	require.NoError(t, q.CreateJob(ctx,
		job))

	run := baseRun(job, newID())
	run.Status = domain.RunStateCompleted
	require.NoError(t, q.CreateRun(ctx,
		run))

	past := time.Now().UTC().Add(-48 * time.Hour)
	if _, err := testDB.Pool.Exec(ctx,
		"UPDATE runs SET state='completed', finished_at=$1 WHERE id=$2", past, run.ID); err != nil {
		require.Failf(t, "test failure",

			"update finished_at: %v", err)
	}

	masked, err := q.DeleteRunsByOrgOlderThan(ctx, orgID, 24*time.Hour)
	require.NoError(t, err)
	require.EqualValues(t, 1, masked)

	// Physically still there.
	var count int
	err = testDB.Pool.QueryRow(ctx, "SELECT COUNT(*) FROM runs WHERE id = $1", run.ID).Scan(&count)
	require.NoError(t, err)
	assert.EqualValues(t, 1, count)

	var visibleUntil *time.Time
	err = testDB.Pool.QueryRow(ctx, "SELECT visible_until FROM runs WHERE id = $1", run.ID).Scan(&visibleUntil)
	require.NoError(t, err)
	assert.NotNil(t, visibleUntil)
}

func TestMaskRunsByOrgOlderThan_IdempotentWithinSameCutoff(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	orgID := "org-mask-idem-" + newID()
	projectID := testutil.ID("proj-mask-idem-" + newID())
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{ID: projectID,

		OrgID: orgID, Name: "P",
	}))

	job := baseJob(newID(), projectID)
	require.NoError(t, q.CreateJob(ctx,
		job))

	run := baseRun(job, newID())
	run.Status = domain.RunStateCompleted
	require.NoError(t, q.CreateRun(ctx,
		run))

	past := time.Now().UTC().Add(-48 * time.Hour)
	_, _ = testDB.Pool.Exec(ctx,
		"UPDATE runs SET state='completed', finished_at=$1 WHERE id=$2", past, run.ID)

	first, err := q.DeleteRunsByOrgOlderThan(ctx, orgID, 24*time.Hour)
	require.NoError(t, err)
	assert.EqualValues(t, 1, first)

	// Second call sees the mask and skips the row.
	second, err := q.DeleteRunsByOrgOlderThan(ctx, orgID, 24*time.Hour)
	require.NoError(t, err)
	assert.EqualValues(t, 0, second)

}

func TestMaskRunsByOrgOlderThan_MasksWholeBatch(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	orgID := "org-mask-batch-" + newID()
	projectID := testutil.ID("proj-mask-batch-" + newID())
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{ID: projectID,

		OrgID: orgID, Name: "P",
	}))

	job := baseJob(newID(), projectID)
	require.NoError(t, q.CreateJob(ctx,
		job))

	// Enqueue a batch and mark them all as old terminal.
	for range 50 {
		r := baseRun(job, newID())
		r.Status = domain.RunStateCompleted
		require.NoError(t, q.CreateRun(ctx,
			r))

	}
	past := time.Now().UTC().Add(-48 * time.Hour)
	_, _ = testDB.Pool.Exec(ctx,
		"UPDATE runs SET state='completed', finished_at=$1 WHERE project_id=$2", past, projectID)

	masked, err := q.DeleteRunsByOrgOlderThan(ctx, orgID, 24*time.Hour)
	require.NoError(t, err)
	require.EqualValues(t, 50, masked)

	var visible int
	err = testDB.Pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM runs
		WHERE project_id = $1
		  AND visible_until IS NULL
	`, projectID).Scan(&visible)
	require.NoError(t, err)
	require.Zero(t, visible)
}
