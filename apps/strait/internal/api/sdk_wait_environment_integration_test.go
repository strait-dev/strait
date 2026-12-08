//go:build integration

package api

import (
	"context"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// environmentOf binds a run to a new environment of its project.
func (f *spawnFixture) environmentOf(t *testing.T, runID, slug string) string {
	t.Helper()
	ctx := context.Background()
	scope, err := store.NewProjectScope(f.job.ProjectID)
	require.NoError(t, err)
	env := &domain.Environment{ID: testutil.ID("env-" + slug), ProjectID: f.job.ProjectID, Name: slug, Slug: slug}
	require.NoError(t, f.q.CreateEnvironment(ctx, scope, env))
	_, err = f.db.Pool.Exec(ctx, `UPDATE runs SET environment_id = $2 WHERE id = $1`, runID, env.ID)
	require.NoError(t, err)
	return env.ID
}

func (f *spawnFixture) waitEnvironments(t *testing.T, runID string) []string {
	t.Helper()
	rows, err := f.db.Pool.Query(context.Background(),
		`SELECT COALESCE(environment_id::text, '') FROM event_triggers WHERE job_run_id = $1 ORDER BY requested_at`, runID)
	require.NoError(t, err)
	defer rows.Close()
	var got []string
	for rows.Next() {
		var env string
		require.NoError(t, rows.Scan(&env))
		got = append(got, env)
	}
	require.NoError(t, rows.Err())
	return got
}

// A wait records the environment of its run, whatever the run token carries.
func TestIntegration_JobRunWaitRecordsTheRunEnvironment(t *testing.T) {
	f := newSpawnFixture(t, "")

	t.Run("ENV-EMIT-020 a wait for an event records the environment of its run", func(t *testing.T) {
		parent := f.newParent(t)
		env := f.environmentOf(t, parent.ID, "staging")

		f.mustWaitForEvent(t, parent.ID)

		assert.Equal(t, []string{env}, f.waitEnvironments(t, parent.ID))
	})

	t.Run("ENV-EMIT-021 a wait of a run in no environment records none", func(t *testing.T) {
		parent := f.newParent(t)

		f.mustWaitForEvent(t, parent.ID)

		assert.Equal(t, []string{""}, f.waitEnvironments(t, parent.ID))
	})

	t.Run("ENV-EMIT-022 the wait on an awaited child records the environment of the parent", func(t *testing.T) {
		parent := f.newParent(t)
		env := f.environmentOf(t, parent.ID, "prod")
		_, err := f.db.Pool.Exec(context.Background(), `UPDATE jobs SET environment_id = $2 WHERE id = $1`, f.job.ID, env)
		require.NoError(t, err)

		f.mustSpawn(t, parent.ID)

		assert.Equal(t, []string{env}, f.waitEnvironments(t, parent.ID))
	})
}
