//go:build integration

package api

import (
	"context"
	"net/http"
	"testing"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChildRunAdmission(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	st := store.NewWithContextRouting(db.Pool)
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  st,
		Queue:  newTriggerLimitPgQueQueue(t, db),
		TxPool: db.Pool,
	})
	t.Cleanup(srv.Close)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-child-runs", Name: "child runs"}))
	parentJob := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
	childJob := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})

	newParent := func(t *testing.T) *domain.JobRun {
		t.Helper()
		return testutil.MustCreateRun(t, ctx, st, parentJob, &testutil.RunOpts{Status: testutil.Ptr(domain.RunStateRunning)})
	}
	// seed gives the parent n runs, linked through the given column.
	seed := func(t *testing.T, parentID, column string, n int) {
		t.Helper()
		template := testutil.MustCreateRun(t, ctx, st, childJob, &testutil.RunOpts{Status: testutil.Ptr(domain.RunStateCompleted)})
		_, err := db.Pool.Exec(ctx, `
			INSERT INTO runs
			SELECT (jsonb_populate_record(r, jsonb_build_object('id', uuidv7(), $3::text, $2::uuid))).*
			FROM runs r, generate_series(1, $4::int)
			WHERE r.id = $1`, template.ID, parentID, column, n)
		require.NoError(t, err)
	}
	count := func(t *testing.T, query string, args ...any) int {
		t.Helper()
		var n int
		require.NoError(t, db.Pool.QueryRow(ctx, query, args...).Scan(&n))
		return n
	}
	spawn := func(parent *domain.JobRun, slug string, await bool) error {
		attemptCtx := context.WithValue(ctx, ctxRunAttemptKey, parent.Attempt)
		_, err := srv.handleSDKSpawn(attemptCtx, &SDKSpawnInput{RunID: parent.ID, Body: SDKSpawnRequest{
			JobSlug: slug, ProjectID: projectID, AwaitCompletion: await,
		}})
		return err
	}
	status := func(t *testing.T, err error) int {
		t.Helper()
		var statusErr huma.StatusError
		require.ErrorAs(t, err, &statusErr)
		return statusErr.GetStatus()
	}

	t.Run("SEC-080 concurrent spawns cannot pass the child cap", func(t *testing.T) {
		parent := newParent(t)
		seed(t, parent.ID, "parent_run_id", domain.MaxRunChildren-2)
		seed(t, parent.ID, "continued_from_run_id", 1)

		var wg conc.WaitGroup
		errs := make([]error, 8)
		for i := range errs {
			wg.Go(func() { errs[i] = spawn(parent, childJob.Slug, false) })
		}
		wg.Wait()

		created := 0
		for _, err := range errs {
			if err == nil {
				created++
				continue
			}
			assert.Equal(t, http.StatusConflict, status(t, err), "%v", err)
		}
		assert.Equal(t, 1, created)
		assert.Equal(t, domain.MaxRunChildren, count(t,
			`SELECT count(*) FROM runs WHERE parent_run_id = $1 OR continued_from_run_id = $1`, parent.ID))

		foreign, err := store.NewProjectScope(testutil.ID("project-foreign"))
		require.NoError(t, err)
		seen, err := st.CountChildRunsForUpdate(ctx, foreign, parent.ID, domain.MaxRunChildren)
		require.NoError(t, err)
		assert.Zero(t, seen, "another project cannot count the parent's runs")
	})

	t.Run("SEC-080 a spawn refused at the cap leaves an awaiting parent running", func(t *testing.T) {
		parent := newParent(t)
		seed(t, parent.ID, "parent_run_id", domain.MaxRunChildren)

		assert.Equal(t, http.StatusConflict, status(t, spawn(parent, childJob.Slug, true)))
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM runs WHERE id = $1 AND state = 'running'`, parent.ID))
	})

	t.Run("SEC-080 a spawned run passes the job rate limit like a trigger", func(t *testing.T) {
		limited := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
		_, err := db.Pool.Exec(ctx, `UPDATE jobs SET rate_limit_max = 1, rate_limit_window_secs = 600 WHERE id = $1`, limited.ID)
		require.NoError(t, err)
		parent := newParent(t)

		require.NoError(t, spawn(parent, limited.Slug, false))
		assert.Equal(t, http.StatusTooManyRequests, status(t, spawn(parent, limited.Slug, true)))
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, limited.ID))
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM runs WHERE id = $1 AND state = 'running'`, parent.ID))
		assert.Equal(t, 1, count(t, `SELECT lineage_depth FROM runs WHERE definition_id = $1`, limited.ID))
	})
}
