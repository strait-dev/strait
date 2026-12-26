//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestRoleHoldersIntegration(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	t.Run("ACC-182 a role change reads the holders of the changed roles in its project and no others", func(t *testing.T) {
		projectID, otherID := accProject(t, ctx, q), accProject(t, ctx, q)
		parent := accRole(t, ctx, q, projectID, "parent", "", "jobs:read")
		child := accRole(t, ctx, q, projectID, "child", parent.ID, "runs:read")
		unrelated := accRole(t, ctx, q, projectID, "unrelated", "", "jobs:read")
		foreign := accRole(t, ctx, q, otherID, "foreign", "", "jobs:read")
		for _, member := range []domain.ProjectMemberRole{
			{ProjectID: projectID, UserID: "user-parent", RoleID: parent.ID},
			{ProjectID: projectID, UserID: "user-child", RoleID: child.ID},
			{ProjectID: projectID, UserID: "user-unrelated", RoleID: unrelated.ID},
			{ProjectID: otherID, UserID: "user-foreign", RoleID: foreign.ID},
		} {
			require.NoError(t, q.AssignMemberRole(ctx, &member))
		}
		scope, err := store.NewProjectScope(projectID)
		require.NoError(t, err)

		got, err := q.ListMemberUserIDsByRolesScoped(ctx, scope, []string{parent.ID, child.ID, foreign.ID})
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"user-parent", "user-child"}, got)

		none, err := q.ListMemberUserIDsByRolesScoped(ctx, scope, []string{})
		require.NoError(t, err)
		assert.Empty(t, none)
	})
}
