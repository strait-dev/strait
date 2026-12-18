//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestHealthScoreScope(t *testing.T) {
	ctx := context.Background()
	const url = "https://api.example.com/hook?token=url-secret"
	projectA, projectB := testutil.ID("health-scope-a"), testutil.ID("health-scope-b")
	environment := testutil.ID("health-scope-env")
	record := func(t *testing.T, q *store.Queries, key string, success float64) {
		t.Helper()
		_, err := q.AtomicRecordHealthResult(ctx, key, success, 0, 1-success, success, 0.5, 0.5, 0.3, 0.2, 10)
		require.NoError(t, err)
	}

	t.Run("INS-047 one URL in two projects and an environment has three rows that do not change each other", func(t *testing.T) {
		mustClean(t, ctx)
		// The store has the role of the binary, on the sessions dispatch uses.
		q := mustStore(t)
		a, b := dispatch.EndpointKey(projectA, "", url), dispatch.EndpointKey(projectB, "", url)
		inEnvironment := dispatch.EndpointKey(projectA, environment, url)
		record(t, q, a, 0)
		record(t, q, b, 1)
		record(t, q, inEnvironment, 1)
		before, err := q.GetEndpointHealthScore(ctx, b)
		require.NoError(t, err)
		for range 5 {
			record(t, q, a, 0)
		}

		after, err := q.GetEndpointHealthScore(ctx, b)
		require.NoError(t, err)
		assert.Equal(t, before, after)
		scoreA, err := q.GetEndpointHealthScore(ctx, a)
		require.NoError(t, err)
		assert.Less(t, scoreA.HealthScore, after.HealthScore)

		type owner struct{ Project, Environment string }
		owners := map[string]owner{}
		rows, err := testDB.Pool.Query(ctx, `SELECT endpoint_url, project_id::text, COALESCE(environment_id::text, '') FROM endpoint_health_scores`)
		require.NoError(t, err)
		defer rows.Close()
		for rows.Next() {
			var key string
			var o owner
			require.NoError(t, rows.Scan(&key, &o.Project, &o.Environment))
			owners[key] = o
		}
		require.NoError(t, rows.Err())
		assert.Equal(t, map[string]owner{a: {projectA, ""}, b: {projectB, ""}, inEnvironment: {projectA, environment}}, owners)
	})

	t.Run("INS-047 a session of one project sees only its own scores", func(t *testing.T) {
		mustClean(t, ctx)
		q := mustStore(t)
		record(t, q, dispatch.EndpointKey(projectA, "", url), 1)
		record(t, q, dispatch.EndpointKey(projectB, "", url), 1)
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		_, err = tx.Exec(ctx, `SET LOCAL ROLE strait_app`)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, `SELECT set_config('app.current_project_id', $1, true)`, projectA)
		require.NoError(t, err)

		rows, err := tx.Query(ctx, `SELECT project_id::text FROM endpoint_health_scores`)
		require.NoError(t, err)
		var seen []string
		for rows.Next() {
			var id string
			require.NoError(t, rows.Scan(&id))
			seen = append(seen, id)
		}
		require.NoError(t, rows.Err())
		assert.Equal(t, []string{projectA}, seen)
	})

	t.Run("INS-049 the table holds no URL and refuses one", func(t *testing.T) {
		mustClean(t, ctx)
		q := mustStore(t)
		record(t, q, dispatch.EndpointKey(projectA, "", url), 1)
		var found int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT count(*) FROM endpoint_health_scores h WHERE h::text LIKE '%url-secret%' OR h::text LIKE '%example.com%'`).Scan(&found))
		assert.Zero(t, found)

		for _, raw := range []string{url, "project:" + projectA + ":endpoint:" + url, dispatch.EndpointKey("", "", url)} {
			_, err := q.AtomicRecordHealthResult(ctx, raw, 1, 0, 0, 1, 0.5, 0.5, 0.3, 0.2, 10)
			require.Error(t, err, raw)
		}
	})

	t.Run("INS-048 a project purge deletes the scores of that project only", func(t *testing.T) {
		mustClean(t, ctx)
		q := mustStore(t)
		kept := dispatch.EndpointKey(projectB, "", url)
		record(t, q, dispatch.EndpointKey(projectA, "", url), 1)
		record(t, q, dispatch.EndpointKey(projectA, environment, url), 1)
		record(t, q, kept, 1)

		_, err := testDB.Pool.Exec(ctx, `INSERT INTO projects (id, org_id, name, deleted_at) VALUES ($1, org_id_of('health-org'), 'a', now())`, projectA)
		require.NoError(t, err)

		batch, err := q.PurgeProjectBatch(ctx, mustProjectScope(t, projectA), time.Now().Add(time.Minute), 1000)
		require.NoError(t, err)
		require.True(t, batch.Done)

		var left []string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT array_agg(endpoint_url) FROM endpoint_health_scores`).Scan(&left))
		assert.Equal(t, []string{kept}, left)
	})
}

const beforeHealthScoreScope = 901499

func TestHealthScoreScopeMigration(t *testing.T) {
	ctx := context.Background()

	t.Run("INS-047 INS-049 a score under a raw URL is dropped and one under a project's key is kept", func(t *testing.T) {
		pool, connStr := blankDatabase(t)
		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, embeddedUpTo(t, beforeHealthScoreScope))))
		project := testutil.ID("health-migration")
		kept := dispatch.EndpointKey(project, "", "https://example.com/hook")
		for _, key := range []string{kept, "https://example.com/hook?token=url-secret", "project::endpoint:abc"} {
			_, err := pool.Exec(ctx, `INSERT INTO endpoint_health_scores (endpoint_url, health_score) VALUES ($1, 40)`, key)
			require.NoError(t, err)
		}

		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, nil)))

		var keys, projects []string
		require.NoError(t, pool.QueryRow(ctx,
			`SELECT array_agg(endpoint_url), array_agg(project_id::text) FROM endpoint_health_scores`).Scan(&keys, &projects))
		assert.Equal(t, []string{kept}, keys)
		assert.Equal(t, []string{project}, projects)
	})
}
