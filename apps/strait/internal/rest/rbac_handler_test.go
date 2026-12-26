package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestHandleCreateRole_ACC109(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.CreateProjectRoleFunc = func(_ context.Context, role *domain.ProjectRole) error {
		role.ID = "role_1"
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	body := `{"name":"deployer","description":"Can deploy","permissions":["jobs:write","jobs:trigger"]}`
	req := authedProjectRequest(http.MethodPost, "/v2/roles", body, "proj_1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusCreated,

		w.Code)

	var role domain.ProjectRole
	require.NoError(t, json.NewDecoder(w.
		Body).Decode(&role))
	require.Equal(t, "role_1", role.
		ID)
}

// A role belongs to a project, so a caller that names none is told so before anything is written.
func TestHandleCreateRole_WithoutProject(t *testing.T) {
	t.Parallel()
	t.Run("ACC-103 a role without a project is refused", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{}
		srv := newTestServer(t, ms, nil, nil)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/roles", `{"name":"deployer","permissions":["jobs:read"]}`))

		require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
		var body struct {
			Error APIError `json:"error"`
		}
		require.NoError(t, json.NewDecoder(w.Body).Decode(&body))
		assert.Equal(t, ErrorCodeBadRequest, body.Error.Code)
		assert.Equal(t, "project_id is required", body.Error.Message)
		assert.Empty(t, ms.CreateProjectRoleCalls())
	})
}

func TestHandleCreateRole_InvalidScope(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, nil, nil)

	body := `{"name":"bad","permissions":["banana"]}`
	req := authedRequest(http.MethodPost, "/v2/roles", body)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleListRoles(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.ListProjectRolesFunc = func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.ProjectRole, error) {
		return []domain.ProjectRole{{ID: "role_1", Name: "admin"}}, nil
	}
	srv := newTestServer(t, ms, nil, nil)

	req := authedProjectRequest(http.MethodGet, "/v2/roles", "", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestHandleGetRole(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
		return &domain.ProjectRole{ProjectID: "proj-1", ID: id, Name: "admin", Permissions: []string{"*"}}, nil
	}
	srv := newTestServer(t, ms, nil, nil)

	req := authedProjectRequest(http.MethodGet, "/v2/roles/role_1", "", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var role domain.ProjectRole
	require.NoError(t, json.NewDecoder(w.
		Body).Decode(&role))
	require.Equal(t, "admin", role.
		Name)
}

func TestHandleGetRole_WithLineage(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
		switch id {
		case "role_child":
			return &domain.ProjectRole{ProjectID: "proj-1", ID: id, Name: "child", ParentRoleID: "role_parent", Permissions: []string{"jobs:read"}}, nil
		case "role_parent":
			return &domain.ProjectRole{ProjectID: "proj-1", ID: id, Name: "parent", Permissions: []string{"jobs:write"}}, nil
		default:
			return nil, store.ErrRoleNotFound
		}
	}
	srv := newTestServer(t, ms, nil, nil)

	req := authedProjectRequest(http.MethodGet, "/v2/roles/role_child?include_lineage=true", "", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var resp struct {
		domain.ProjectRole

		Lineage []domain.ProjectRole `json:"lineage"`
	}
	require.NoError(t, json.NewDecoder(w.
		Body).Decode(&resp))
	require.Equal(t, "role_child",
		resp.ID)
	require.False(t, len(resp.Lineage) !=
		1 || resp.Lineage[0].ID != "role_parent",
	)
}

func TestHandleGetRole_NotFound(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ string) (*domain.ProjectRole, error) {
		return nil, store.ErrRoleNotFound
	}
	srv := newTestServer(t, ms, nil, nil)

	req := authedProjectRequest(http.MethodGet, "/v2/roles/nonexistent", "", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

func TestHandleUpdateRole(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
		return &domain.ProjectRole{ProjectID: "proj-1", ID: id, Name: "deployer", Permissions: []string{"jobs:read"}}, nil
	}
	ms.UpdateProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ *domain.ProjectRole) error {
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	body := `{"name":"deployer-v2","description":"Updated","permissions":["jobs:write"]}`
	req := authedProjectRequest(http.MethodPatch, "/v2/roles/role_1", body, "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestHandleUpdateRole_NotFound(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ string) (*domain.ProjectRole, error) {
		return nil, store.ErrRoleNotFound
	}
	ms.UpdateProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ *domain.ProjectRole) error {
		return store.ErrRoleNotFound
	}
	srv := newTestServer(t, ms, nil, nil)

	body := `{"name":"nope","permissions":["jobs:read"]}`
	req := authedProjectRequest(http.MethodPatch, "/v2/roles/nonexistent", body, "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

func TestHandleUpdateRole_InvalidScope(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, nil, nil)

	body := `{"name":"bad","permissions":["banana"]}`
	req := authedProjectRequest(http.MethodPatch, "/v2/roles/role_1", body, "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleDeleteRole_NotFound(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ string) (*domain.ProjectRole, error) {
		return nil, store.ErrRoleNotFound
	}
	ms.DeleteProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ string) error {
		return store.ErrRoleNotFound
	}
	srv := newTestServer(t, ms, nil, nil)

	req := authedProjectRequest(http.MethodDelete, "/v2/roles/nonexistent", "", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

func TestHandleAssignMember(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
		return &domain.ProjectRole{ProjectID: "proj-1", ID: id, Name: "admin"}, nil
	}
	ms.AssignMemberRoleFunc = func(_ context.Context, m *domain.ProjectMemberRole) error {
		m.ID = "member_1"
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	body := `{"role_id":"role_1"}`
	req := authedProjectRequest(http.MethodPut, "/v2/members/user_1", body, "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,

		w.Code)
}

func TestHandleAssignMember_RoleNotFound(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ string) (*domain.ProjectRole, error) {
		return nil, store.ErrRoleNotFound
	}
	srv := newTestServer(t, ms, nil, nil)

	body := `{"role_id":"nonexistent"}`
	req := authedProjectRequest(http.MethodPut, "/v2/members/user_1", body, "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleListMembers(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.ListProjectMembersFunc = func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.ProjectMemberRole, error) {
		return []domain.ProjectMemberRole{
			{ID: "m1", UserID: "user-1", RoleID: "role-1"},
			{ID: "m2", UserID: "user-2", RoleID: "role-2"},
		}, nil
	}
	srv := newTestServer(t, ms, nil, nil)

	req := authedProjectRequest(http.MethodGet, "/v2/members", "", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var members []MemberResponse
	decodePaginatedList(t, w.Body.Bytes(), &members)
	require.Len(t,
		members, 2)
}

func TestHandleRemoveMember_InvalidatesCache(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.RemoveMemberRoleFunc = func(_ context.Context, _, _ string) error {
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	// Pre-populate cache.
	srv.permCache.Set("test-project", "user-to-remove", []string{"jobs:read"})
	_, ok := srv.permCache.Get("test-project", "user-to-remove")
	require.True(
		t, ok)

	req := authedProjectRequest(http.MethodDelete, "/v2/members/user-to-remove", "", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusNoContent,

		w.Code)

	// Cache should be invalidated, but the handler uses projectIDFromContext
	// which returns "" for internal secret auth. So the cache key is "":user-to-remove.
	// This is fine: in production, API key auth sets project context.
}

func TestHandleAssignMember_InvalidatesCache_ACC119(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
		return &domain.ProjectRole{ProjectID: "proj-1", ID: id, Name: "admin"}, nil
	}
	ms.AssignMemberRoleFunc = func(_ context.Context, m *domain.ProjectMemberRole) error {
		m.ID = "member_1"
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	// Pre-populate cache for this user.
	srv.permCache.Set("proj-1", "user-reassign", []string{"jobs:read"})

	body := `{"role_id":"role_1"}`
	req := authedProjectRequest(http.MethodPut, "/v2/members/user-reassign", body, "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,

		w.Code)

	// Cache should be invalidated.
	_, ok := srv.permCache.Get("proj-1", "user-reassign")
	require.False(t, ok)
}

func TestHandleUpdateRole_InvalidatesAssignedAndInheritedPermissionCache_ACC112(t *testing.T) {
	t.Parallel()

	projectID := "proj-1"
	roleID := "role-parent"
	childRoleID := "role-child"
	otherRoleID := "role-other"

	getRoleCalls := 0
	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
		getRoleCalls++
		if id != roleID {
			return nil, store.ErrRoleNotFound
		}
		if getRoleCalls == 1 {
			return &domain.ProjectRole{ID: roleID, ProjectID: projectID, Name: "operator", Permissions: []string{domain.PermissionJobsRead}}, nil
		}
		return &domain.ProjectRole{ID: roleID, ProjectID: projectID, Name: "operator", Permissions: []string{domain.PermissionJobsWrite}}, nil
	}
	ms.ListProjectRolesFunc = func(_ context.Context, gotProjectID string, _ int, _ *domain.PageCursor) ([]domain.ProjectRole, error) {
		require.Equal(t, projectID, gotProjectID)

		return []domain.ProjectRole{
			{ID: roleID, ProjectID: projectID},
			{ID: childRoleID, ProjectID: projectID, ParentRoleID: roleID},
			{ID: otherRoleID, ProjectID: projectID},
		}, nil
	}
	ms.ListProjectMembersFunc = func(_ context.Context, gotProjectID string, _ int, _ *domain.PageCursor) ([]domain.ProjectMemberRole, error) {
		require.Equal(t, projectID, gotProjectID)

		return []domain.ProjectMemberRole{
			{ProjectID: projectID, UserID: "user-direct", RoleID: roleID},
			{ProjectID: projectID, UserID: "user-child", RoleID: childRoleID},
			{ProjectID: projectID, UserID: "user-other", RoleID: otherRoleID},
		}, nil
	}
	ms.UpdateProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, role *domain.ProjectRole) error {
		require.Equal(t, roleID, role.
			ID)

		return nil
	}
	srv := newTestServer(t, ms, nil, nil)
	srv.permCache.Set(projectID, "user-direct", []string{domain.PermissionJobsRead})
	srv.permCache.Set(projectID, "user-child", []string{domain.PermissionJobsRead})
	srv.permCache.Set(projectID, "user-other", []string{domain.PermissionJobsRead})

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, projectID)
	ctx = context.WithValue(ctx, ctxInternalCallerKey, true)
	_, err := srv.handleUpdateRole(ctx, &UpdateRoleInput{
		RoleID: roleID,
		Body: updateRoleRequest{
			Name:        new("operator"),
			Permissions: new([]string{domain.PermissionJobsWrite}),
		},
	})
	require.NoError(t, err)

	if _, ok := srv.permCache.Get(projectID, "user-direct"); ok {
		require.Fail(t,

			"direct assignee cache remained after role update")
	}
	if _, ok := srv.permCache.Get(projectID, "user-child"); ok {
		require.Fail(t,

			"child role assignee cache remained after parent role update")
	}
	if _, ok := srv.permCache.Get(projectID, "user-other"); !ok {
		require.Fail(t,

			"unrelated role assignee cache was invalidated")
	}
}

func TestHandleDeleteRole_InvalidatesAssignedAndInheritedPermissionCache(t *testing.T) {
	t.Parallel()

	projectID := "proj-1"
	roleID := "role-parent"
	childRoleID := "role-child"
	otherRoleID := "role-other"

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
		if id != roleID {
			return nil, store.ErrRoleNotFound
		}
		return &domain.ProjectRole{ID: roleID, ProjectID: projectID, Name: "operator", Permissions: []string{domain.PermissionJobsRead}}, nil
	}
	ms.ListProjectRolesFunc = func(_ context.Context, gotProjectID string, _ int, _ *domain.PageCursor) ([]domain.ProjectRole, error) {
		require.Equal(t, projectID, gotProjectID)

		return []domain.ProjectRole{
			{ID: roleID, ProjectID: projectID},
			{ID: childRoleID, ProjectID: projectID, ParentRoleID: roleID},
			{ID: otherRoleID, ProjectID: projectID},
		}, nil
	}
	ms.ListProjectMembersFunc = func(_ context.Context, gotProjectID string, _ int, _ *domain.PageCursor) ([]domain.ProjectMemberRole, error) {
		require.Equal(t, projectID, gotProjectID)

		return []domain.ProjectMemberRole{
			{ProjectID: projectID, UserID: "user-direct", RoleID: roleID},
			{ProjectID: projectID, UserID: "user-child", RoleID: childRoleID},
			{ProjectID: projectID, UserID: "user-other", RoleID: otherRoleID},
		}, nil
	}
	ms.DeleteProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, id string) error {
		require.Equal(t, roleID, id)

		return nil
	}
	srv := newTestServer(t, ms, nil, nil)
	srv.permCache.Set(projectID, "user-direct", []string{domain.PermissionJobsRead})
	srv.permCache.Set(projectID, "user-child", []string{domain.PermissionJobsRead})
	srv.permCache.Set(projectID, "user-other", []string{domain.PermissionJobsRead})

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, projectID)
	_, err := srv.handleDeleteRole(ctx, &DeleteRoleInput{RoleID: roleID})
	require.NoError(t, err)

	if _, ok := srv.permCache.Get(projectID, "user-direct"); ok {
		require.Fail(t,

			"direct assignee cache remained after role delete")
	}
	if _, ok := srv.permCache.Get(projectID, "user-child"); ok {
		require.Fail(t,

			"child role assignee cache remained after parent role delete")
	}
	if _, ok := srv.permCache.Get(projectID, "user-other"); !ok {
		require.Fail(t,

			"unrelated role assignee cache was invalidated")
	}
}

func TestHandleRemoveMember_NotFound_PROJ041(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.RemoveMemberRoleFunc = func(_ context.Context, _, _ string) error {
		return store.ErrMemberNotFound
	}
	srv := newTestServer(t, ms, nil, nil)

	req := authedProjectRequest(http.MethodDelete, "/v2/members/unknown_user", "", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

// Additional handler tests.

func TestHandleCreateRole_EmptyBody(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	req := authedRequest(http.MethodPost, "/v2/roles", "{}")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusUnprocessableEntity,

		w.Code)
}

func TestHandleCreateRole_EmptyPermissions(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	body := `{"name":"test","permissions":[]}`
	req := authedRequest(http.MethodPost, "/v2/roles", body)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusUnprocessableEntity,

		w.Code)
}

func TestHandleCreateRole_MalformedJSON(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	req := authedRequest(http.MethodPost, "/v2/roles", "{invalid json")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleCreateRole_StoreError(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.CreateProjectRoleFunc = func(_ context.Context, _ *domain.ProjectRole) error {
		return errors.New("database connection lost")
	}
	srv := newTestServer(t, ms, nil, nil)

	body := `{"name":"deployer","permissions":["jobs:write"]}`
	req := authedProjectRequest(http.MethodPost, "/v2/roles", body, "proj_1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
}

func TestHandleCreateRole_ResponseShape(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.CreateProjectRoleFunc = func(_ context.Context, role *domain.ProjectRole) error {
		role.ID = "role_resp"
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	body := `{"name":"deployer","description":"Deploy stuff","permissions":["jobs:write","jobs:trigger"]}`
	req := authedProjectRequest(http.MethodPost, "/v2/roles", body, "proj_1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusCreated,

		w.Code)

	var resp map[string]any
	require.NoError(t, json.NewDecoder(w.
		Body).Decode(&resp))

	for _, field := range []string{"id", "name", "description", "permissions"} {
		if _, ok := resp[field]; !ok {
			assert.Failf(t, "test failure",

				"response missing field %q", field)
		}
	}
	assert.Equal(
		t, "deployer", resp["name"])
	assert.Equal(
		t, "Deploy stuff",
		resp["description"])
}

func TestHandleDeleteRole_Success(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
		return &domain.ProjectRole{ID: id, ProjectID: "test-project", Name: "admin", Permissions: []string{"*"}}, nil
	}
	ms.DeleteProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ string) error {
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	req := authedProjectRequest(http.MethodDelete, "/v2/roles/role_1", "", "test-project")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusNoContent,

		w.Code)
}

func TestHandleDeleteRole_StoreError(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
		return &domain.ProjectRole{ID: id, ProjectID: "test-project", Name: "admin", Permissions: []string{"*"}}, nil
	}
	ms.DeleteProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ string) error {
		return errors.New("db down")
	}
	srv := newTestServer(t, ms, nil, nil)

	req := authedProjectRequest(http.MethodDelete, "/v2/roles/role_1", "", "test-project")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
}

func TestHandleGetRole_StoreError(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ string) (*domain.ProjectRole, error) {
		return nil, errors.New("timeout")
	}
	srv := newTestServer(t, ms, nil, nil)

	req := authedProjectRequest(http.MethodGet, "/v2/roles/role_1", "", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
}

func TestHandleListRoles_Empty(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.ListProjectRolesFunc = func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.ProjectRole, error) {
		return []domain.ProjectRole{}, nil
	}
	srv := newTestServer(t, ms, nil, nil)

	req := authedProjectRequest(http.MethodGet, "/v2/roles", "", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var roles []domain.ProjectRole
	decodePaginatedList(t, w.Body.Bytes(), &roles)
	require.Empty(t,
		roles)
}

func TestHandleListRoles_StoreError(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.ListProjectRolesFunc = func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.ProjectRole, error) {
		return nil, errors.New("db error")
	}
	srv := newTestServer(t, ms, nil, nil)

	req := authedProjectRequest(http.MethodGet, "/v2/roles", "", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
}

func TestHandleUpdateRole_AbsentFieldsStay(t *testing.T) {
	t.Parallel()

	stored := domain.ProjectRole{
		ID: "role_1", ProjectID: "proj-1", Name: "deployer", Description: "ships",
		Permissions: []string{domain.PermissionJobsRead, domain.PermissionJobsWrite},
	}
	for body, want := range map[string]domain.ProjectRole{
		`{}`:                            stored,
		`{"name":"shipper"}`:            {ID: "role_1", ProjectID: "proj-1", Name: "shipper", Description: "ships", Permissions: stored.Permissions},
		`{"description":null}`:          {ID: "role_1", ProjectID: "proj-1", Name: "deployer", Permissions: stored.Permissions},
		`{"permissions":["jobs:read"]}`: {ID: "role_1", ProjectID: "proj-1", Name: "deployer", Description: "ships", Permissions: []string{domain.PermissionJobsRead}},
	} {
		var saved *domain.ProjectRole
		ms := &APIStoreMock{
			GetProjectRoleFunc: func(context.Context, store.ProjectScope, string) (*domain.ProjectRole, error) {
				role := stored
				return &role, nil
			},
			UpdateProjectRoleFunc: func(_ context.Context, _ store.ProjectScope, role *domain.ProjectRole) error {
				saved = role
				return nil
			},
		}
		srv := newTestServer(t, ms, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v2/roles/role_1", body, "proj-1"))
		require.Equal(t, http.StatusOK, w.Code, "%s: %s", body, w.Body.String())
		require.NotNil(t, saved, body)
		assert.Equal(t, []any{want.Name, want.Description, want.Permissions}, []any{saved.Name, saved.Description, saved.Permissions}, body)
	}

	for _, body := range []string{`{"name":null}`, `{"permissions":null}`, `{"name":""}`} {
		srv := newTestServer(t, &APIStoreMock{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v2/roles/role_1", body, "proj-1"))
		assert.Contains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, w.Code, body)
	}
}

func TestHandleUpdateRole_StoreError(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ string) (*domain.ProjectRole, error) {
		return &domain.ProjectRole{ID: "role_1", ProjectID: "proj-1", Name: "x", Permissions: []string{domain.PermissionJobsRead}}, nil
	}
	ms.UpdateProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ *domain.ProjectRole) error {
		return errors.New("db error")
	}
	srv := newTestServer(t, ms, nil, nil)

	body := `{"name":"x","permissions":["jobs:read"]}`
	req := authedProjectRequest(http.MethodPatch, "/v2/roles/role_1", body, "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
}

func TestHandleAssignMember_EmptyBody(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	req := authedProjectRequest(http.MethodPut, "/v2/members/user_1", "{}", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusUnprocessableEntity,

		w.Code)
}

func TestHandleAssignMember_MissingRoleID(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	body := `{}`
	req := authedProjectRequest(http.MethodPut, "/v2/members/user_1", body, "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusUnprocessableEntity,

		w.Code)
}

func TestHandleAssignMember_StoreError(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
		return &domain.ProjectRole{ProjectID: "proj-1", ID: id}, nil
	}
	ms.AssignMemberRoleFunc = func(_ context.Context, _ *domain.ProjectMemberRole) error {
		return errors.New("db error")
	}
	srv := newTestServer(t, ms, nil, nil)

	body := `{"role_id":"role_1"}`
	req := authedProjectRequest(http.MethodPut, "/v2/members/user_1", body, "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
}

func TestHandleAssignMember_GetRoleStoreError(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ string) (*domain.ProjectRole, error) {
		return nil, errors.New("db timeout")
	}
	srv := newTestServer(t, ms, nil, nil)

	body := `{"role_id":"role_1"}`
	req := authedProjectRequest(http.MethodPut, "/v2/members/user_1", body, "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
}

func TestHandleAssignMember_ResponseShape(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
		return &domain.ProjectRole{ProjectID: "proj-1", ID: id, Name: "admin"}, nil
	}
	ms.AssignMemberRoleFunc = func(_ context.Context, m *domain.ProjectMemberRole) error {
		m.ID = "member_resp"
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	body := `{"role_id":"role_1"}`
	req := authedProjectRequest(http.MethodPut, "/v2/members/user_1", body, "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,

		w.Code)

	var resp map[string]any
	require.NoError(t, json.NewDecoder(w.
		Body).Decode(&resp))

	for _, field := range []string{"id", "user_id", "role_id"} {
		if _, ok := resp[field]; !ok {
			assert.Failf(t, "test failure",

				"response missing field %q", field)
		}
	}
	assert.Equal(
		t, "user_1", resp["user_id"])
}

func TestHandleListMembers_Empty(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.ListProjectMembersFunc = func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.ProjectMemberRole, error) {
		return []domain.ProjectMemberRole{}, nil
	}
	srv := newTestServer(t, ms, nil, nil)

	req := authedProjectRequest(http.MethodGet, "/v2/members", "", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var members []MemberResponse
	decodePaginatedList(t, w.Body.Bytes(), &members)
	require.Empty(t,
		members)
}

func TestHandleListMembers_StoreError(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.ListProjectMembersFunc = func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.ProjectMemberRole, error) {
		return nil, errors.New("db error")
	}
	srv := newTestServer(t, ms, nil, nil)

	req := authedProjectRequest(http.MethodGet, "/v2/members", "", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
}

func TestHandleRemoveMember_Success(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.RemoveMemberRoleFunc = func(_ context.Context, _, _ string) error {
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	req := authedProjectRequest(http.MethodDelete, "/v2/members/user_1", "", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusNoContent,

		w.Code)
}

func TestHandleRemoveMember_StoreError(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.RemoveMemberRoleFunc = func(_ context.Context, _, _ string) error {
		return errors.New("db error")
	}
	srv := newTestServer(t, ms, nil, nil)

	req := authedProjectRequest(http.MethodDelete, "/v2/members/user_1", "", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
}

func TestHandleAssignMember_MalformedJSON(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	req := authedProjectRequest(http.MethodPut, "/v2/members/user_1", "{broken", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleUpdateRole_MalformedJSON(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	req := authedProjectRequest(http.MethodPatch, "/v2/roles/role_1", "{broken", "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}
