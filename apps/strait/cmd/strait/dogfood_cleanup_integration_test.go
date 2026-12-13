//go:build integration

package main

import (
	"context"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// CFG-057: the dashboard's end to end harness deletes its old rows with SQL of
// its own before any test starts, so every statement of it must run on the
// current schema. A migration that drops or renames what it names fails here.
func TestCFG057_DogfoodHarnessCleanupRunsOnTheCurrentSchema(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	source, err := os.ReadFile("../../../app/scripts/dogfood-local.mjs")
	require.NoError(t, err)
	_, body, found := strings.Cut(string(source), "async function cleanupDogfoodDatabase()")
	require.True(t, found, "the harness no longer has cleanupDogfoodDatabase")
	body, _, found = strings.Cut(body, "\nfunction ")
	require.True(t, found)
	statements := regexp.MustCompile("client\\.query\\(`([^`]*)`").FindAllStringSubmatch(body, -1)
	require.NotEmpty(t, statements, "no cleanup SQL found")

	db, err := testutil.SetupTestDB(ctx, "../../migrations")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })

	// One dogfood job and workflow with their runs, and a job the harness does
	// not own.
	queries := store.New(db.Pool)
	project := testutil.ID("project-dogfood")
	owned := testutil.MustCreateJob(t, ctx, queries, &testutil.JobOpts{
		ProjectID: &project, Name: testutil.Ptr("dogfood-job"),
	})
	run := testutil.MustCreateRun(t, ctx, queries, owned, nil)
	testutil.MustCreateEvent(t, ctx, queries, run.ID, nil)
	workflow := testutil.MustCreateWorkflow(t, ctx, queries, &testutil.WorkflowOpts{
		ProjectID: &project, Name: testutil.Ptr("dogfood-workflow"),
	})
	step := testutil.MustCreateWorkflowStep(t, ctx, queries, workflow.ID,
		&testutil.WorkflowStepOpts{JobID: &owned.ID})
	workflowRun := testutil.MustCreateWorkflowRun(t, ctx, queries, workflow.ID,
		&testutil.WorkflowRunOpts{ProjectID: &project})
	testutil.MustCreateWorkflowStepRun(t, ctx, queries, workflowRun.ID, step.ID, nil)
	kept := testutil.MustCreateJob(t, ctx, queries, &testutil.JobOpts{ProjectID: &project})

	tx, err := db.Pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	for _, statement := range statements {
		require.NotContains(t, statement[1], "${", "interpolated SQL cannot be checked here")
		_, err := tx.Exec(ctx, statement[1])
		require.NoError(t, err)
	}
	require.NoError(t, tx.Commit(ctx))

	var jobs []string
	require.NoError(t, db.Pool.QueryRow(ctx, "SELECT array_agg(id::text) FROM jobs").Scan(&jobs))
	assert.Equal(t, []string{kept.ID}, jobs)
	for _, table := range []string{"runs", "run_events", "workflows", "workflow_runs", "workflow_step_runs"} {
		var rows int
		require.NoError(t, db.Pool.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&rows))
		assert.Zero(t, rows, table)
	}
}
