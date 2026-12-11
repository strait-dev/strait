//go:build integration

package worker_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"
)

// TestExecutorDispatchOpensOnlyTheEndpointOverride pins PROJ-062: a dispatch
// reads one environment variable. Another one that cannot be opened must not stop
// the run, and the override itself still must.
func TestExecutorDispatchOpensOnlyTheEndpointOverride(t *testing.T) {
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "worker-endpoint-override")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })
	require.NoError(t, db.CleanTables(ctx))

	keys, err := crypto.NewLocalKeyProvider(crypto.NewSecretString("0123456789abcdef0123456789abcdef"))
	require.NoError(t, err)
	st := store.New(db.Pool)
	st.SetSealer(projects.NewStoreSealer(projects.NewSealer(keys)))

	projectID := testutil.ID("endpoint-override-project")
	projectScope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	const override = "https://93.184.216.34/override"
	environment := &domain.Environment{Name: "override", Slug: "override", Variables: map[string]string{
		"ENDPOINT_URL": override,
		"UNRELATED":    "value",
	}}
	require.NoError(t, st.CreateEnvironment(ctx, projectScope, environment))
	job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &projectID})
	job.EnvironmentID = environment.ID
	require.NoError(t, st.CreateJob(ctx, job))

	damage := func(name string) {
		t.Helper()
		tag, err := db.Pool.Exec(ctx,
			`UPDATE secrets SET value_sealed = 'not-an-envelope' WHERE environment_id = $1 AND name = $2`,
			environment.ID, name)
		require.NoError(t, err)
		require.EqualValues(t, 1, tag.RowsAffected())
	}
	dispatch := func() (string, error) {
		executor := worker.NewExecutor(worker.ExecutorConfig{Store: st})
		dispatched := *job
		run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID, Attempt: 1}
		_, err := executor.OpenDispatchValuesForTest(ctx, run, &dispatched)
		return dispatched.EndpointURL, err
	}

	damage("UNRELATED")
	endpoint, err := dispatch()
	require.NoError(t, err)
	assert.Equal(t, override, endpoint)

	damage("ENDPOINT_URL")
	endpoint, err = dispatch()
	require.ErrorIs(t, err, store.ErrValueNotOpened)
	assert.Equal(t, job.EndpointURL, endpoint)
}
