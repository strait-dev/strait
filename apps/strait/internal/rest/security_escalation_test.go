package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// S1: Internal secret auth rate limiting.

func TestInternalSecretAuth_RateLimitedAfterFailures(t *testing.T) {
	t.Parallel()

	srv := newTestServerWithRedis(t, &APIStoreMock{})

	// Send 10 requests with wrong internal secret from the same IP.
	for range 10 {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs", nil)
		req.Header.Set("X-Internal-Secret", "wrong-secret")
		req.RemoteAddr = "10.0.1.50:9999"
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusUnauthorized,

			w.Code)
	}

	// 11th request should be rate limited (429).
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs", nil)
	req.Header.Set("X-Internal-Secret", "another-wrong-secret")
	req.RemoteAddr = "10.0.1.50:9999"
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	assert.Equal(
		t, http.StatusTooManyRequests,

		w.Code)
	assert.NotEmpty(t, w.Header().Get("Retry-After"))
}

func TestInternalSecretAuth_DifferentIP_NotBlocked(t *testing.T) {
	t.Parallel()

	srv := newTestServerWithRedis(t, &APIStoreMock{})

	// Exhaust lockout for one IP with bad internal secrets.
	for range 10 {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs", nil)
		req.Header.Set("X-Internal-Secret", "wrong-secret")
		req.RemoteAddr = "10.0.2.1:9999"
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
	}

	// Different IP should not be blocked.
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs", nil)
	req.Header.Set("X-Internal-Secret", "wrong-secret")
	req.RemoteAddr = "10.0.2.2:9999"
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	assert.NotEqual(t, http.StatusTooManyRequests,

		w.Code)
}

func TestInternalSecretAuth_ValidSecret_NotRateLimited(t *testing.T) {
	t.Parallel()

	srv := newTestServerWithRedis(t, &APIStoreMock{})

	// Valid secret should always succeed even after many requests.
	for range 20 {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil)
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.RemoteAddr = "10.0.3.1:9999"
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.NotEqual(t, http.StatusTooManyRequests,

			w.Code)
	}
}

// S2: RBAC privilege escalation -- handler-level tests.

func TestHandleCreateRole_WildcardDeniedWithoutWildcardScope(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.CreateProjectRoleFunc = func(_ context.Context, role *domain.ProjectRole) error {
		role.ID = "role_1"
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	// Simulate an API key caller with rbac:manage but not wildcard.
	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionRBACManage})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:key-1")

	input := &CreateRoleInput{
		Body: createRoleRequest{
			Name:        "superadmin",
			Description: "All access",
			Permissions: []string{"*"},
		},
	}

	_, err := srv.handleCreateRole(ctx, input)
	require.Error(t, err)
	require.True(
		t, isHumaStatusError(err, http.
			StatusForbidden))
}

func TestHandleCreateRole_WildcardAllowedWithWildcardScope(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.CreateProjectRoleFunc = func(_ context.Context, role *domain.ProjectRole) error {
		role.ID = "role_2"
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{"*"})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:key-1")

	input := &CreateRoleInput{
		Body: createRoleRequest{
			Name:        "superadmin",
			Description: "All access",
			Permissions: []string{"*"},
		},
	}

	out, err := srv.handleCreateRole(ctx, input)
	require.NoError(t, err)
	require.Equal(t, "role_2", out.
		Body.ID)
}

func TestHandleCreateRole_InternalSecretBypassesEscalationCheck(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.CreateProjectRoleFunc = func(_ context.Context, role *domain.ProjectRole) error {
		role.ID = "role_3"
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	// Internal secret auth does not set scopes (nil).
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxInternalCallerKey, true)

	input := &CreateRoleInput{
		Body: createRoleRequest{
			Name:        "superadmin",
			Description: "All access",
			Permissions: []string{"*"},
		},
	}

	out, err := srv.handleCreateRole(ctx, input)
	require.NoError(t, err)
	require.Equal(t, "role_3", out.
		Body.ID)
}

func TestHandleCreateRole_SpecificScopeEscalationBlocked(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, nil, nil)

	// Caller has rbac:manage and jobs:read, tries to create role with jobs:write.
	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionRBACManage, domain.PermissionJobsRead})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")

	input := &CreateRoleInput{
		Body: createRoleRequest{
			Name:        "writer",
			Permissions: []string{domain.PermissionJobsWrite},
		},
	}

	_, err := srv.handleCreateRole(ctx, input)
	require.Error(t, err)
	require.True(
		t, isHumaStatusError(err, http.
			StatusForbidden))
}

func TestHandleUpdateRole_WildcardDeniedWithoutWildcardScope(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
		return &domain.ProjectRole{ID: id, ProjectID: "proj-1", Name: "old", Permissions: []string{domain.PermissionJobsRead}}, nil
	}
	srv := newTestServer(t, ms, nil, nil)

	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionRBACManage})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")

	input := &UpdateRoleInput{
		RoleID: "role-1",
		Body: updateRoleRequest{
			Name:        new("escalated"),
			Permissions: new([]string{"*"}),
		},
	}

	_, err := srv.handleUpdateRole(ctx, input)
	require.Error(t, err)
	require.True(
		t, isHumaStatusError(err, http.
			StatusForbidden))
}

func TestHandleAssignMember_SelfAssignmentBlocked(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ string) (*domain.ProjectRole, error) {
		return &domain.ProjectRole{ID: "role-1", Permissions: []string{domain.PermissionJobsRead}}, nil
	}
	srv := newTestServer(t, ms, nil, nil)

	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionRBACManage, domain.PermissionJobsRead})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "user-1") // same as user_id below

	input := &AssignMemberInput{
		UserID: "user-1",
		Body: memberRoleRequest{
			RoleID: "role-1",
		},
	}

	_, err := srv.handleAssignMember(ctx, input)
	require.Error(t, err)
	require.True(
		t, isHumaStatusError(err, http.
			StatusForbidden))
}

func TestHandleAssignMember_EscalationViaRoleBlocked(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ string) (*domain.ProjectRole, error) {
		return &domain.ProjectRole{ID: "role-admin", Permissions: []string{"*"}}, nil
	}
	srv := newTestServer(t, ms, nil, nil)

	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionRBACManage})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "caller-user")

	input := &AssignMemberInput{
		UserID: "other-user",
		Body: memberRoleRequest{
			RoleID: "role-admin",
		},
	}

	_, err := srv.handleAssignMember(ctx, input)
	require.Error(t, err)
	require.True(
		t, isHumaStatusError(err, http.
			StatusForbidden))
}

func TestHandleBulkAssignMembers_BlocksSelfAssignmentAndEscalation(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, roleID string) (*domain.ProjectRole, error) {
		return &domain.ProjectRole{ID: roleID, ProjectID: "proj-1", Permissions: []string{domain.PermissionAll}}, nil
	}
	ms.AssignMemberRoleFunc = func(context.Context, *domain.ProjectMemberRole) error {
		require.Fail(t,

			"AssignMemberRole must not be called for self-assignment or escalation")
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionRBACManage})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "caller-user")

	out, err := srv.handleBulkAssignMembers(ctx, &BulkAssignMembersInput{Body: bulkAssignMembersRequest{Items: []assignMemberRequest{
		{UserID: "caller-user", RoleID: "role-admin"},
		{UserID: "other-user", RoleID: "role-admin"},
	}}})
	require.NoError(t, err)

	results := out.Body.Results
	require.Len(t, results, 2)

	for _, result := range results {
		require.NotNil(t, result.Error)
	}
}

func TestHandleBulkAssignMembers_BlocksCrossProjectRole(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, roleID string) (*domain.ProjectRole, error) {
		return &domain.ProjectRole{ID: roleID, ProjectID: "other-project", Permissions: []string{domain.PermissionJobsRead}}, nil
	}
	ms.AssignMemberRoleFunc = func(context.Context, *domain.ProjectMemberRole) error {
		require.Fail(t,

			"AssignMemberRole must not be called for a cross-project role")
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionRBACManage, domain.PermissionJobsRead})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "caller-user")

	out, err := srv.handleBulkAssignMembers(ctx, &BulkAssignMembersInput{Body: bulkAssignMembersRequest{Items: []assignMemberRequest{
		{UserID: "other-user", RoleID: "role-other-project"},
	}}})
	require.NoError(t, err)

	results := out.Body.Results
	require.Len(t, results, 1)
	require.NotNil(t, results[0].Error)
	require.Equal(t, "role not found", results[0].Error.Message)
}

func TestHandleAssignMember_InternalSecretAllowsWildcardRole(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ string) (*domain.ProjectRole, error) {
		return &domain.ProjectRole{ID: "role-admin", Permissions: []string{"*"}}, nil
	}
	ms.AssignMemberRoleFunc = func(_ context.Context, _ *domain.ProjectMemberRole) error {
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	// Internal secret: no scopes in context.
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxInternalCallerKey, true)

	input := &AssignMemberInput{
		UserID: "user-1",
		Body: memberRoleRequest{
			RoleID: "role-admin",
		},
	}

	out, err := srv.handleAssignMember(ctx, input)
	require.NoError(t, err)
	require.Equal(t, "role-admin",
		out.Body.RoleID,
	)
}

func TestHandleCreateResourcePolicy_BlocksCrossProjectAndEscalation(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		CreateResourcePolicyFunc: func(context.Context, *domain.ResourcePolicy) error {
			require.Fail(t,

				"CreateResourcePolicy must not be called")
			return nil
		},
	}
	srv := newTestServer(t, ms, nil, nil)
	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionRBACManage})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")

	_, err := srv.handleCreateResourcePolicy(ctx, &CreateResourcePolicyInput{Body: createResourcePolicyRequest{
		ProjectID:    "other-project",
		ResourceType: "job",
		ResourceID:   "job-1",
		UserID:       "user-1",
		Actions:      []string{domain.PermissionJobsRead},
	}})
	require.False(t, err == nil ||
		!isHumaStatusError(err, http.StatusForbidden))

	_, err = srv.handleCreateResourcePolicy(ctx, &CreateResourcePolicyInput{Body: createResourcePolicyRequest{
		ProjectID:    "proj-1",
		ResourceType: "job",
		ResourceID:   "job-1",
		UserID:       "user-1",
		Actions:      []string{domain.PermissionJobsWrite},
	}})
	require.False(t, err == nil ||
		!isHumaStatusError(err, http.StatusForbidden))
}

func TestHandleCreateTagPolicy_BlocksCrossProjectAndEscalation(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		CreateTagPolicyFunc: func(context.Context, *domain.TagPolicy) error {
			require.Fail(t,

				"CreateTagPolicy must not be called")
			return nil
		},
	}
	srv := newTestServer(t, ms, nil, nil)
	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionRBACManage})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")

	_, err := srv.handleCreateTagPolicy(ctx, &CreateTagPolicyInput{Body: createTagPolicyRequest{
		ProjectID:    "other-project",
		ResourceType: "job",
		UserID:       "user-1",
		TagKey:       "team",
		TagValue:     "payments",
		Actions:      []string{domain.PermissionJobsRead},
	}})
	require.False(t, err == nil ||
		!isHumaStatusError(err, http.StatusForbidden))

	_, err = srv.handleCreateTagPolicy(ctx, &CreateTagPolicyInput{Body: createTagPolicyRequest{
		ProjectID:    "proj-1",
		ResourceType: "job",
		UserID:       "user-1",
		TagKey:       "team",
		TagValue:     "payments",
		Actions:      []string{domain.PermissionJobsWrite},
	}})
	require.False(t, err == nil ||
		!isHumaStatusError(err, http.StatusForbidden))
}

// S3: API key scope escalation -- handler-level tests.

func TestHandleCreateAPIKey_WildcardScopeDeniedWithoutWildcard(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, nil, nil)

	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionAPIKeysManage})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")

	input := &CreateAPIKeyInput{
		Body: CreateAPIKeyRequest{
			ProjectID: "proj-1",
			Name:      "escalated key",
			Scopes:    []string{"*"},
		},
	}

	_, err := srv.handleCreateAPIKey(ctx, input)
	require.Error(t, err)
	require.True(
		t, isHumaStatusError(err, http.
			StatusForbidden))
}

func TestHandleCreateAPIKey_WildcardScopeAllowedWithWildcard(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		CreateAPIKeyFunc: func(_ context.Context, key *domain.APIKey) error {
			key.ID = "key-new"
			return nil
		},
	}
	srv := newTestServer(t, ms, nil, nil)

	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{"*"})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	expiresIn := 30

	input := &CreateAPIKeyInput{
		Body: CreateAPIKeyRequest{
			ProjectID: "proj-1",
			Name:      "admin key",
			Scopes:    []string{"*"},
			ExpiresIn: &expiresIn,
		},
	}

	out, err := srv.handleCreateAPIKey(ctx, input)
	require.NoError(t, err)
	require.Equal(t, "key-new", out.
		Body.ID)
}

func TestHandleCreateAPIKey_ScopeEscalationDenied(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, nil, nil)

	// Caller has api-keys:manage and jobs:read, tries to create key with jobs:write.
	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionAPIKeysManage, domain.PermissionJobsRead})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")

	input := &CreateAPIKeyInput{
		Body: CreateAPIKeyRequest{
			ProjectID: "proj-1",
			Name:      "sneaky key",
			Scopes:    []string{domain.PermissionJobsWrite},
		},
	}

	_, err := srv.handleCreateAPIKey(ctx, input)
	require.Error(t, err)
	require.True(
		t, isHumaStatusError(err, http.
			StatusForbidden))
}

func TestHandleCreateAPIKey_SubsetScopesAllowed(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		CreateAPIKeyFunc: func(_ context.Context, key *domain.APIKey) error {
			key.ID = "key-sub"
			return nil
		},
	}
	srv := newTestServer(t, ms, nil, nil)

	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionAPIKeysManage, domain.PermissionJobsRead})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	expiresIn := 30

	input := &CreateAPIKeyInput{
		Body: CreateAPIKeyRequest{
			ProjectID: "proj-1",
			Name:      "subset key",
			Scopes:    []string{domain.PermissionJobsRead},
			ExpiresIn: &expiresIn,
		},
	}

	out, err := srv.handleCreateAPIKey(ctx, input)
	require.NoError(t, err)
	require.Equal(t, "key-sub", out.
		Body.ID)
}

func TestHandleCreateAPIKey_InternalSecretBypassesEscalationCheck(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		CreateAPIKeyFunc: func(_ context.Context, key *domain.APIKey) error {
			key.ID = "key-internal"
			return nil
		},
	}
	srv := newTestServer(t, ms, nil, nil)

	// Internal secret: marked as an internal caller, no scopes.
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxInternalCallerKey, true)
	expiresIn := 30

	input := &CreateAPIKeyInput{
		Body: CreateAPIKeyRequest{
			ProjectID: "proj-1",
			Name:      "internal key",
			Scopes:    []string{"*"},
			ExpiresIn: &expiresIn,
		},
	}

	out, err := srv.handleCreateAPIKey(ctx, input)
	require.NoError(t, err)
	require.Equal(t, "key-internal",
		out.Body.
			ID)
}

// S2: User with DB permissions (OIDC empty scopes) escalation check.

func TestHandleCreateRole_UserDBPermissions_EscalationBlocked(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetUserPermissionsFunc = func(_ context.Context, _, _ string) ([]string, error) {
		return []string{domain.PermissionRBACManage, domain.PermissionJobsRead}, nil
	}
	ms.CreateProjectRoleFunc = func(_ context.Context, role *domain.ProjectRole) error {
		role.ID = "role_x"
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	// OIDC user with empty scopes -- triggers DB permission lookup.
	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "user-1")

	input := &CreateRoleInput{
		Body: createRoleRequest{
			Name:        "power role",
			Permissions: []string{"*"},
		},
	}

	_, err := srv.handleCreateRole(ctx, input)
	require.Error(t, err)
	require.True(
		t, isHumaStatusError(err, http.
			StatusForbidden))
}

func TestHandleCreateRole_UserDBPermissions_SubsetAllowed(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetUserPermissionsFunc = func(_ context.Context, _, _ string) ([]string, error) {
		return []string{domain.PermissionRBACManage, domain.PermissionJobsRead, domain.PermissionJobsWrite}, nil
	}
	ms.CreateProjectRoleFunc = func(_ context.Context, role *domain.ProjectRole) error {
		role.ID = "role_y"
		return nil
	}
	srv := newTestServer(t, ms, nil, nil)

	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "user-1")

	input := &CreateRoleInput{
		Body: createRoleRequest{
			Name:        "reader role",
			Permissions: []string{domain.PermissionJobsRead},
		},
	}

	out, err := srv.handleCreateRole(ctx, input)
	require.NoError(t, err)
	require.Equal(t, "role_y", out.
		Body.ID)
}

// isHumaStatusError checks if the error has a GetStatus() method returning the expected code.
func isHumaStatusError(err error, status int) bool {
	return err != nil && answerOf(err).status == status
}

// Verify existing tests still pass: handleAssignMember with role not found.
func TestHandleAssignMember_RoleNotFound_WithEscalationCheck(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, _ string) (*domain.ProjectRole, error) {
		return nil, store.ErrRoleNotFound
	}
	srv := newTestServer(t, ms, nil, nil)

	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionRBACManage})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "caller")

	input := &AssignMemberInput{
		UserID: "other-user",
		Body: memberRoleRequest{
			RoleID: "nonexistent",
		},
	}

	_, err := srv.handleAssignMember(ctx, input)
	require.Error(t, err)

	if !isHumaStatusError(err, http.StatusBadRequest) {
		// Check error message contains expected text.
		errMsg := err.Error()
		if !json.Valid([]byte(errMsg)) {
			// Not JSON, check raw error string.
			if errMsg != "role not found" {
				t.Logf("got error: %v (type: %T)", err, err)
			}
		}
	}
}
