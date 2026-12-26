//go:build integration

package migrationlint_test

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

// SDK-088, SEC-080: a run that had started children before the migration keeps
// its open waits for them and its total, so its wait still ends and its child
// limit still holds.
func TestRunChildWaitsBackfill(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	tdb, err := testutil.SetupSharedTestDB(ctx, migrationsRelPath, "migrationlint-child-waits")
	require.NoError(t, err)
	defer tdb.Cleanup(ctx)
	require.NoError(t, tdb.CleanTables(ctx))

	st := store.New(tdb.Pool)
	projectID := testutil.ID("project-child-backfill")
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-backfill", Name: "backfill"}))
	job := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
	running, completed := domain.RunStateRunning, domain.RunStateCompleted
	parent := testutil.MustCreateRun(t, ctx, st, job, &testutil.RunOpts{Status: &running})
	testutil.MustCreateRun(t, ctx, st, job, &testutil.RunOpts{Status: &completed, ParentRunID: &parent.ID})
	awaited := testutil.MustCreateRun(t, ctx, st, job, &testutil.RunOpts{Status: &running, ParentRunID: &parent.ID})
	next := testutil.BuildRun(job, &testutil.RunOpts{Status: &running})
	next.ContinuationOf = parent.ID
	require.NoError(t, st.CreateRun(ctx, next))

	require.NoError(t, st.UpdateRunStatus(ctx, parent.ID, domain.RunStateRunning, domain.RunStateWaiting, nil))
	testutil.MustAwaitChild(t, ctx, st, parent, awaited.ID)

	m := newFileMigrator(t, tdb.ConnStr)
	require.NoError(t, m.Migrate(35))
	require.NoError(t, m.Migrate(36))

	var remaining, started int
	require.NoError(t, tdb.Pool.QueryRow(ctx,
		`SELECT remaining_children, started_children FROM run_child_waits WHERE run_id = $1`,
		parent.ID).Scan(&remaining, &started))
	assert.Equal(t, 1, remaining)
	assert.Equal(t, 3, started)
}
