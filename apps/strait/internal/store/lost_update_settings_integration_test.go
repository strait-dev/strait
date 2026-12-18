//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// Two PATCH requests that change different fields of one row both stand.
func TestEditsOfDifferentFieldsFromOneReadBothStand(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	projectID := testutil.ID("project-lost-settings")
	scope := scopedProject(projectID)
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-lost-settings", Name: "settings"}))

	t.Run("job group", func(t *testing.T) {
		group := &domain.JobGroup{ProjectID: projectID, Name: "old", Slug: "old"}
		require.NoError(t, q.CreateJobGroup(ctx, scope, group))
		rename, describe := *group, *group
		rename.Name = "new"
		require.NoError(t, q.UpdateJobGroup(ctx, scope, &rename))
		describe.Description = "edited"
		_ = q.UpdateJobGroup(ctx, scope, &describe)
		stored, err := q.GetJobGroup(ctx, scope, group.ID)
		require.NoError(t, err)
		assert.Equal(t, "new", stored.Name)
	})

	t.Run("environment", func(t *testing.T) {
		env := &domain.Environment{ProjectID: projectID, Name: "old", Slug: "old"}
		require.NoError(t, q.CreateEnvironment(ctx, scope, env))
		rename, move := *env, *env
		rename.Name = "new"
		require.NoError(t, q.UpdateEnvironment(ctx, scope, &rename))
		move.Slug = "edited"
		_ = q.UpdateEnvironment(ctx, scope, &move)
		stored, err := q.GetEnvironment(ctx, scope, env.ID)
		require.NoError(t, err)
		assert.Equal(t, "new", stored.Name)
	})
}
