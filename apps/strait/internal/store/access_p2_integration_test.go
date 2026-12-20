//go:build integration

package store_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

func accProject(t *testing.T, ctx context.Context, q *store.Queries) string {
	t.Helper()
	id := testutil.ID("proj-acc-" + newID())
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: id, Name: "acc " + id}))
	return id
}

func accRole(t *testing.T, ctx context.Context, q *store.Queries, projectID, name, parent string, perms ...string) *domain.ProjectRole {
	t.Helper()
	role := &domain.ProjectRole{ProjectID: projectID, Name: name, Permissions: perms, ParentRoleID: parent}
	require.NoError(t, q.CreateProjectRole(ctx, role))
	return role
}

func TestAccessKeyRotationIntegrationP2(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	t.Run("ACC-045 two concurrent rotations of one key: exactly one wins and one replacement exists", func(t *testing.T) {
		projectID := accProject(t, ctx, q)
		old := &domain.APIKey{ProjectID: projectID, Name: "old", KeyHash: "hash-old-" + newID(), KeyPrefix: "strait_old_", Scopes: []string{"jobs:read"}}
		require.NoError(t, q.CreateAPIKey(ctx, old))

		start := make(chan struct{})
		errs := make(chan error, 8)
		wg := tasks.New(t)
		for i := range 8 {
			wg.Go(func() {
				<-start
				next := &domain.APIKey{ProjectID: projectID, Name: fmt.Sprintf("new-%d", i), KeyHash: "hash-new-" + newID(), KeyPrefix: "strait_new_", Scopes: []string{"jobs:read"}}
				errs <- q.CreateRotatedAPIKeyScoped(ctx, scopedProject(projectID), old.ID, next, time.Now().Add(time.Hour))
			})
		}
		close(start)
		wg.Wait()
		close(errs)

		wins, conflicts := 0, 0
		for err := range errs {
			switch {
			case err == nil:
				wins++
			case errors.Is(err, store.ErrAPIKeyNotRotatable):
				conflicts++
			default:
				require.NoError(t, err, "only a typed conflict may fail a rotation")
			}
		}
		assert.Equal(t, 1, wins)
		assert.Equal(t, 7, conflicts)

		var keys int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM api_keys WHERE project_id = $1`, projectID).Scan(&keys))
		assert.Equal(t, 2, keys, "the old key plus exactly one replacement; every losing key was rolled back")

		after, err := q.GetAPIKeyByID(ctx, scopedProject(old.ProjectID), old.ID)
		require.NoError(t, err)
		assert.NotEmpty(t, after.ReplacedByKeyID)
		assert.NotNil(t, after.GraceExpiresAt)
	})
}

func TestAccessRBACIntegrationP2(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	t.Run("ACC-114 system roles are seeded once and a rerun adds none", func(t *testing.T) {
		projectID := accProject(t, ctx, q)
		require.NoError(t, q.SeedProjectSystemRoles(ctx, projectID))
		first, err := q.ListProjectRolesScoped(ctx, scopedProject(projectID), 50, nil)
		require.NoError(t, err)
		require.Len(t, first, len(domain.BuiltInRolePermissions))

		require.NoError(t, q.SeedProjectSystemRoles(ctx, projectID))
		require.NoError(t, q.SeedProjectSystemRoles(ctx, projectID))
		second, err := q.ListProjectRolesScoped(ctx, scopedProject(projectID), 50, nil)
		require.NoError(t, err)
		require.Len(t, second, len(domain.BuiltInRolePermissions))

		ids := map[string]string{}
		for _, r := range first {
			assert.True(t, r.IsSystem, r.Name)
			assert.ElementsMatch(t, domain.BuiltInRolePermissions[r.Name], r.Permissions, r.Name)
			ids[r.Name] = r.ID
		}
		for _, r := range second {
			assert.Equal(t, ids[r.Name], r.ID, "a rerun keeps the original row for %s", r.Name)
		}
		for name := range domain.BuiltInRolePermissions {
			assert.Contains(t, ids, name)
		}
	})

	t.Run("ACC-117 a tag policy grants its actions on matching tags only, and removing the tag or policy removes access", func(t *testing.T) {
		projectID := accProject(t, ctx, q)
		const user = "user-tag"
		require.NoError(t, q.CreateTagPolicy(ctx, &domain.TagPolicy{
			ProjectID: projectID, ResourceType: "job", UserID: user, TagKey: "team", TagValue: "payments", Actions: []string{"read", "trigger"},
		}))
		require.NoError(t, q.CreateTagPolicy(ctx, &domain.TagPolicy{
			ProjectID: projectID, ResourceType: "job", UserID: user, TagKey: "tier", Actions: []string{"read"},
		}))

		got, err := q.GetTagPolicyActionsScoped(ctx, scopedProject(projectID), "job", user, map[string]string{"team": "payments"})
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"read", "trigger"}, got, "matching key and value")

		got, err = q.GetTagPolicyActionsScoped(ctx, scopedProject(projectID), "job", user, map[string]string{"team": "growth"})
		require.NoError(t, err)
		assert.Empty(t, got, "same key, other value")

		got, err = q.GetTagPolicyActionsScoped(ctx, scopedProject(projectID), "job", user, map[string]string{"tier": "anything"})
		require.NoError(t, err)
		assert.Equal(t, []string{"read"}, got, "a policy with no value matches any value of its key")

		got, err = q.GetTagPolicyActionsScoped(ctx, scopedProject(projectID), "job", user, map[string]string{})
		require.NoError(t, err)
		assert.Empty(t, got, "tag removed from the resource means access removed")

		got, err = q.GetTagPolicyActionsScoped(ctx, scopedProject(projectID), "job", "other-user", map[string]string{"team": "payments"})
		require.NoError(t, err)
		assert.Empty(t, got, "another user holds no grant")

		got, err = q.GetTagPolicyActionsScoped(ctx, scopedProject(projectID), "pipeline", user, map[string]string{"team": "payments"})
		require.NoError(t, err)
		assert.Empty(t, got, "another resource type")

		other := accProject(t, ctx, q)
		got, err = q.GetTagPolicyActionsScoped(ctx, scopedProject(other), "job", user, map[string]string{"team": "payments"})
		require.NoError(t, err)
		assert.Empty(t, got, "another project")

		policies, err := q.ListTagPoliciesScoped(ctx, scopedProject(projectID), "job", user, 10, nil)
		require.NoError(t, err)
		require.Len(t, policies, 2)
		for _, p := range policies {
			_, _, delErr := q.DeleteTagPolicy(ctx, projectID, p.ID)
			require.NoError(t, delErr)
		}
		got, err = q.GetTagPolicyActionsScoped(ctx, scopedProject(projectID), "job", user, map[string]string{"team": "payments"})
		require.NoError(t, err)
		assert.Empty(t, got, "policy removed means access removed")
	})

	t.Run("ACC-120 assigning the same role to the same user twice returns the existing assignment and keeps one row", func(t *testing.T) {
		projectID := accProject(t, ctx, q)
		role := accRole(t, ctx, q, projectID, "viewer-x", "", "jobs:read")

		first := &domain.ProjectMemberRole{ProjectID: projectID, UserID: "user-dup", RoleID: role.ID, GrantedBy: "admin"}
		require.NoError(t, q.AssignMemberRole(ctx, first))
		second := &domain.ProjectMemberRole{ProjectID: projectID, UserID: "user-dup", RoleID: role.ID, GrantedBy: "admin"}
		require.NoError(t, q.AssignMemberRole(ctx, second))

		assert.Equal(t, first.ID, second.ID, "the second call returns the stored assignment, not a new id")
		assert.True(t, first.CreatedAt.Equal(second.CreatedAt))

		var rows int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT COUNT(*) FROM project_member_roles WHERE project_id = $1 AND user_id = $2`, projectID, "user-dup").Scan(&rows))
		assert.Equal(t, 1, rows)
	})

	t.Run("ACC-111 a role parent that creates a cycle is a typed error and the lookup never loops", func(t *testing.T) {
		projectID := accProject(t, ctx, q)
		a := accRole(t, ctx, q, projectID, "a", "", "jobs:read")
		b := accRole(t, ctx, q, projectID, "b", a.ID, "runs:read")
		c := accRole(t, ctx, q, projectID, "c", b.ID, "logs:read")

		for name, parent := range map[string]string{"itself": a.ID, "its child": b.ID, "its grandchild": c.ID} {
			a.ParentRoleID = parent
			err := q.UpdateProjectRole(ctx, scopedProject(a.ProjectID), a)
			require.ErrorIs(t, err, store.ErrRoleParentCycle, name)
		}
		a.ParentRoleID = ""

		// A cycle forced past the API (a corrupt row) must still terminate.
		_, err := testDB.Pool.Exec(ctx, `UPDATE project_roles SET parent_role_id = $1 WHERE id = $2`, c.ID, a.ID)
		require.NoError(t, err)
		require.NoError(t, q.AssignMemberRole(ctx, &domain.ProjectMemberRole{ProjectID: projectID, UserID: "user-cycle", RoleID: c.ID}))
		lookupCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		perms, err := q.GetUserPermissionsScoped(lookupCtx, scopedProject(projectID), "user-cycle")
		require.NoError(t, err, "the lookup must finish on a cyclic chain")
		assert.ElementsMatch(t, []string{"jobs:read", "runs:read", "logs:read"}, perms)
	})

	t.Run("ACC-111 a chain deeper than the lookup bound is cut, not followed forever", func(t *testing.T) {
		projectID := accProject(t, ctx, q)
		const depth = 60
		parent := ""
		var last *domain.ProjectRole
		for i := range depth {
			last = accRole(t, ctx, q, projectID, fmt.Sprintf("chain-%02d", i), parent, fmt.Sprintf("perm:%02d", i))
			parent = last.ID
		}
		require.NoError(t, q.AssignMemberRole(ctx, &domain.ProjectMemberRole{ProjectID: projectID, UserID: "user-deep", RoleID: last.ID}))

		lookupCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		perms, err := q.GetUserPermissionsScoped(lookupCtx, scopedProject(projectID), "user-deep")
		require.NoError(t, err)
		assert.Len(t, perms, 32, "the lookup follows at most 32 levels")
		assert.Contains(t, perms, fmt.Sprintf("perm:%02d", depth-1), "the member's own role is always included")
	})
}
