//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func rbacGrantCtx(scopes ...string) context.Context {
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-rbac")
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:rbac")
	ctx = context.WithValue(ctx, ctxScopesKey, scopes)
	return ctx
}

func TestRBACInheritance_CreateRoleRequiresGrantOfInheritedParentPermissions_ACC110(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetProjectRoleFunc: func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
			require.Equal(t, "role-parent",
				id)

			return &domain.ProjectRole{
				ID:          "role-parent",
				ProjectID:   "proj-rbac",
				Permissions: []string{domain.PermissionJobsWrite},
			}, nil
		},
		CreateProjectRoleFunc: func(_ context.Context, _ *domain.ProjectRole) error {
			require.Fail(t,

				"CreateProjectRole must not run when parent grants permissions the caller lacks")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	_, err := srv.handleCreateRole(rbacGrantCtx(domain.PermissionJobsRead), &CreateRoleInput{Body: createRoleRequest{
		Name:         "child",
		Permissions:  []string{domain.PermissionJobsRead},
		ParentRoleID: "role-parent",
	}})
	require.True(
		t, isHumaStatusError(err, http.
			StatusForbidden,
		))
}

func TestRBACInheritance_UpdateRoleRequiresGrantOfInheritedParentPermissions(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetProjectRoleFunc: func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
			switch id {
			case "role-child":
				return &domain.ProjectRole{
					ID:          "role-child",
					ProjectID:   "proj-rbac",
					Permissions: []string{domain.PermissionJobsRead},
				}, nil
			case "role-parent":
				return &domain.ProjectRole{
					ID:          "role-parent",
					ProjectID:   "proj-rbac",
					Permissions: []string{domain.PermissionJobsWrite},
				}, nil
			default:
				require.Failf(t, "test failure", "unexpected role lookup %q", id)
				return nil, nil
			}
		},
		UpdateProjectRoleFunc: func(_ context.Context, _ store.ProjectScope, _ *domain.ProjectRole) error {
			require.Fail(t,

				"UpdateProjectRole must not run when parent grants permissions the caller lacks")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	_, err := srv.handleUpdateRole(rbacGrantCtx(domain.PermissionJobsRead), &UpdateRoleInput{
		RoleID: "role-child",
		Body: updateRoleRequest{
			Name:         new("child"),
			Permissions:  new([]string{domain.PermissionJobsRead}),
			ParentRoleID: new("role-parent"),
		},
	})
	require.True(
		t, isHumaStatusError(err, http.
			StatusForbidden,
		))
}

func TestRBACInheritance_AssignMemberRequiresGrantOfInheritedParentPermissions(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetProjectRoleFunc: func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
			switch id {
			case "role-child":
				return &domain.ProjectRole{
					ID:           "role-child",
					ProjectID:    "proj-rbac",
					Permissions:  []string{domain.PermissionJobsRead},
					ParentRoleID: "role-parent",
				}, nil
			case "role-parent":
				return &domain.ProjectRole{
					ID:          "role-parent",
					ProjectID:   "proj-rbac",
					Permissions: []string{domain.PermissionJobsWrite},
				}, nil
			default:
				require.Failf(t, "test failure", "unexpected role lookup %q", id)
				return nil, nil
			}
		},
		AssignMemberRoleFunc: func(_ context.Context, _ *domain.ProjectMemberRole) error {
			require.Fail(t,

				"AssignMemberRole must not run when parent grants permissions the caller lacks")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	_, err := srv.handleAssignMember(rbacGrantCtx(domain.PermissionJobsRead), &AssignMemberInput{UserID: "user-target", Body: memberRoleRequest{
		RoleID: "role-child",
	}})
	require.True(
		t, isHumaStatusError(err, http.
			StatusForbidden,
		))
}

func TestRBACInheritance_BulkAssignRejectsInheritedParentEscalation(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetProjectRoleFunc: func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
			switch id {
			case "role-child":
				return &domain.ProjectRole{
					ID:           "role-child",
					ProjectID:    "proj-rbac",
					Permissions:  []string{domain.PermissionJobsRead},
					ParentRoleID: "role-parent",
				}, nil
			case "role-parent":
				return &domain.ProjectRole{
					ID:          "role-parent",
					ProjectID:   "proj-rbac",
					Permissions: []string{domain.PermissionJobsWrite},
				}, nil
			default:
				require.Failf(t, "test failure", "unexpected role lookup %q", id)
				return nil, nil
			}
		},
		AssignMemberRoleFunc: func(_ context.Context, _ *domain.ProjectMemberRole) error {
			require.Fail(t,

				"AssignMemberRole must not run when parent grants permissions the caller lacks")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	out, err := srv.handleBulkAssignMembers(rbacGrantCtx(domain.PermissionJobsRead), &BulkAssignMembersInput{Body: bulkAssignMembersRequest{
		Items: []assignMemberRequest{{UserID: "user-target", RoleID: "role-child"}},
	}})
	require.NoError(t, err)

	results := out.Body.Results
	require.Len(t, results, 1)
	require.NotNil(t, results[0].Error)
}
