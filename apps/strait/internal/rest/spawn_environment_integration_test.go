//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// A run token acts for one run, so it reaches no further than the environment
// that run belongs to.
func TestRunTokenStaysInItsEnvironment(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	st := store.NewWithContextRouting(appRoleScopedPool(t, db))
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  st,
		Queue:  newTriggerLimitPgQueQueue(t, db),
		TxPool: appRoleScopedPool(t, db),
	})
	closeOnCleanup(t, srv)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-spawn-env", Name: "spawn environments"}))
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	environment := func(slug string) string {
		env := &domain.Environment{ProjectID: projectID, Name: slug, Slug: slug}
		require.NoError(t, st.CreateEnvironment(ctx, scope, env))
		return env.ID
	}
	staging, production := environment("staging"), environment("production")

	move := func(t *testing.T, job *domain.Job, environmentID string) {
		t.Helper()
		_, err := db.Pool.Exec(ctx, `UPDATE jobs SET environment_id = NULLIF($2, '')::uuid WHERE id = $1`, job.ID, environmentID)
		require.NoError(t, err)
	}
	jobIn := func(t *testing.T, environmentID string) *domain.Job {
		t.Helper()
		job := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
		move(t, job, environmentID)
		return job
	}
	running := func(t *testing.T, job *domain.Job) *domain.JobRun {
		t.Helper()
		return testutil.MustCreateRun(t, ctx, st, job, &testutil.RunOpts{Status: testutil.Ptr(domain.RunStateRunning)})
	}
	attempt := func(run *domain.JobRun) context.Context {
		return context.WithValue(ctx, ctxRunAttemptKey, run.Attempt)
	}
	spawn := func(parent *domain.JobRun, job *domain.Job, await bool) error {
		_, err := srv.handleSDKSpawn(attempt(parent), &SDKSpawnInput{RunID: parent.ID, Body: SDKSpawnRequest{
			JobSlug: job.Slug, ProjectID: projectID, AwaitCompletion: await, Payload: json.RawMessage(`{}`),
		}})
		return err
	}
	runsOf := func(t *testing.T, job *domain.Job) int {
		t.Helper()
		var n int
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE definition_id = $1`, job.ID).Scan(&n))
		return n
	}
	assertNotFound := func(t *testing.T, err error) {
		t.Helper()
		var statusErr huma.StatusError
		require.ErrorAs(t, err, &statusErr)
		assert.Equal(t, http.StatusNotFound, statusErr.GetStatus())
	}

	stagingParentJob := jobIn(t, staging)

	t.Run("ACC-161 a staging run cannot spawn a production job", func(t *testing.T) {
		target, parent := jobIn(t, production), running(t, stagingParentJob)

		assertNotFound(t, spawn(parent, target, true))

		assert.Zero(t, runsOf(t, target))
		var state string
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, parent.ID).Scan(&state))
		assert.Equal(t, "running", state, "a refused spawn leaves an awaiting parent as it was")
	})

	t.Run("ACC-161 a staging run cannot spawn a job in no environment", func(t *testing.T) {
		target := jobIn(t, "")

		assertNotFound(t, spawn(running(t, stagingParentJob), target, false))

		assert.Zero(t, runsOf(t, target))
	})

	t.Run("ACC-161 a staging run spawns a staging job", func(t *testing.T) {
		target := jobIn(t, staging)

		require.NoError(t, spawn(running(t, stagingParentJob), target, false))

		assert.Equal(t, 1, runsOf(t, target))
	})

	t.Run("ACC-161 a run in no environment spawns across the project", func(t *testing.T) {
		target := jobIn(t, production)

		require.NoError(t, spawn(running(t, jobIn(t, "")), target, false))

		assert.Equal(t, 1, runsOf(t, target))
	})

	t.Run("ACC-161 a continuation does not follow its job into another environment", func(t *testing.T) {
		job := jobIn(t, staging)
		parent := running(t, job)
		move(t, job, production)

		_, err := srv.handleSDKContinue(attempt(parent), &SDKContinueInput{RunID: parent.ID})

		assertNotFound(t, err)
		assert.Equal(t, 1, runsOf(t, job))
	})
}
