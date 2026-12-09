//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The run lists of a project hold the project of the caller, and a scope of one environment lists
// the runs of that environment's jobs only.
func TestScopedRunListsHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	projectID := owner.ProjectID()

	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: projectID, Name: "runs", OrgID: "org-" + newID()}))
	require.NoError(t, q.CreateEnvironment(ctx, owner,
		&domain.Environment{ID: testutil.ID("env-prod"), ProjectID: projectID, Name: "Production", Slug: "production"}))
	job := baseJob(newID(), projectID)
	job.EnvironmentID = testutil.ID("env-prod")
	require.NoError(t, q.CreateJob(ctx, job))
	run := mustCreateRun(t, ctx, q, job)

	reads := []struct {
		name  string
		count func(scope store.ProjectScope) (int, error)
	}{
		{"ListRunsByProjectScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListRunsByProjectScoped(ctx, scope, nil, nil, nil, nil, nil, nil, nil, nil, nil, 10, nil)
			return len(rows), err
		}},
		{"ListRunsByProjectFilteredScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListRunsByProjectFilteredScoped(ctx, scope, nil, nil, "", "", nil, nil, nil, nil, nil, nil, nil, nil, 10, nil)
			return len(rows), err
		}},
	}
	for _, read := range reads {
		t.Run("DB-004 the owner lists its runs: "+read.name, func(t *testing.T) {
			n, err := read.count(owner)
			require.NoError(t, err)
			assert.Equal(t, 1, n)
		})
		t.Run("DB-004 another project lists nothing: "+read.name, func(t *testing.T) {
			n, err := read.count(other)
			require.NoError(t, err)
			assert.Zero(t, n)
		})
		t.Run("DB-013 no scope is refused: "+read.name, func(t *testing.T) {
			_, err := read.count(store.ProjectScope{})
			require.ErrorIs(t, err, store.ErrMissingScope)
		})
	}

	t.Run("DB-004 a scope of another environment lists none of the runs", func(t *testing.T) {
		scope := scopedProjectEnvironment(t, projectID, testutil.ID("env-elsewhere"))
		rows, err := q.ListRunsByProjectFilteredScoped(ctx, scope, nil, nil, "", "", nil, nil, nil, nil, nil, nil, nil, nil, 10, nil)
		require.NoError(t, err)
		assert.Empty(t, rows)
	})
	t.Run("DB-004 a scope of the environment of the job lists the run", func(t *testing.T) {
		scope := scopedProjectEnvironment(t, projectID, job.EnvironmentID)
		rows, err := q.ListRunsByProjectFilteredScoped(ctx, scope, nil, nil, "", "", nil, nil, nil, nil, nil, nil, nil, nil, 10, nil)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		assert.Equal(t, run.ID, rows[0].ID)
	})
	t.Run("DB-004 a soft-deleted project lists no runs", func(t *testing.T) {
		_, err := testDB.Pool.Exec(ctx, `UPDATE projects SET deleted_at = now() WHERE id = $1`, projectID)
		require.NoError(t, err)
		rows, err := q.ListRunsByProjectScoped(ctx, owner, nil, nil, nil, nil, nil, nil, nil, nil, nil, 10, nil)
		require.NoError(t, err)
		assert.Empty(t, rows)
	})
}
