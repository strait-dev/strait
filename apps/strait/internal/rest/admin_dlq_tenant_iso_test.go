package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// TestTenantIso_AdminDLQ_Unmask_UsesScopedFetch verifies that the unmask
// handler routes the run lookup through ownedRun (single fetch +
// scoped) rather than the prior pattern of requireRunAccess + raw GetRun.
// Cross-project runs return 404 and the mutation does not run.
func TestTenantIso_AdminDLQ_Unmask_UsesScopedFetch(t *testing.T) {
	t.Parallel()

	getCalls := 0
	unmaskCalled := false
	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			getCalls++
			return &domain.JobRun{ID: id, ProjectID: "proj-other", JobID: "job-1", Status: domain.RunStateDeadLetter}, nil
		},
		UnmaskDLQRunFunc: func(_ context.Context, _ store.TenantScope, _ string) error {
			unmaskCalled = true
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	req := authedProjectRequest(http.MethodPost, "/v2/dead-letters/run-foreign/unhide", "", "proj-mine")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusNotFound,
		w.Code)
	require.False(t, unmaskCalled)
	require.Equal(t, 1, getCalls)
}

// TestTenantIso_AdminDLQ_Purge_UsesScopedFetch is the symmetric cross-
// project test for the purge endpoint.
func TestTenantIso_AdminDLQ_Purge_UsesScopedFetch(t *testing.T) {
	t.Parallel()

	getCalls := 0
	purgeCalled := false
	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			getCalls++
			return &domain.JobRun{ID: id, ProjectID: "proj-other", JobID: "job-1", Status: domain.RunStateDeadLetter}, nil
		},
		PurgeDLQRunFunc: func(_ context.Context, _ store.TenantScope, _ string) error {
			purgeCalled = true
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	req := authedProjectRequest(http.MethodPost, "/v2/dead-letters/run-foreign/purge", "", "proj-mine")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusNotFound,
		w.Code)
	require.False(t, purgeCalled)
	require.Equal(t, 1, getCalls)
}

func TestRequireAdminScope_UserOIDCMustPassProjectRBAC(t *testing.T) {
	t.Parallel()

	var permissionChecks int
	ms := &APIStoreMock{
		GetUserPermissionsFunc: func(_ context.Context, projectID, userID string) ([]string, error) {
			permissionChecks++
			require.False(t, projectID !=
				"proj-1" || userID !=
				"user-1",
			)

			return []string{domain.PermissionDeadLettersPurge}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	ctx := context.WithValue(context.Background(), ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxActorIDKey, "user-1")
	ctx = context.WithValue(ctx, ctxScopesKey, []string{domain.PermissionDeadLettersPurge})
	ctx = context.WithValue(ctx, ctxOIDCScopeClaimPresentKey, true)
	require.Error(t, srv.requireAdminScope(ctx, domain.PermissionDeadLettersPurge))
	require.Equal(t, 0, permissionChecks)

	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	require.NoError(t, srv.requireAdminScope(ctx,
		domain.PermissionDeadLettersPurge,
	))
	require.Equal(t, 1, permissionChecks)
}

func TestRequireAdminScope_UserOIDCScopesDoNotBypassRBAC(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetUserPermissionsFunc: func(_ context.Context, _, _ string) ([]string, error) {
			return []string{domain.PermissionJobsRead}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	ctx := context.WithValue(context.Background(), ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxActorIDKey, "user-1")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxScopesKey, []string{domain.PermissionDeadLettersPurge})
	ctx = context.WithValue(ctx, ctxOIDCScopeClaimPresentKey, true)
	require.Error(t, srv.requireAdminScope(ctx, domain.PermissionDeadLettersPurge))
}

func TestRequireAdminScope_APIKeyRequiresProjectContext(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	ctx := context.WithValue(context.Background(), ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxScopesKey, []string{domain.PermissionDeadLettersReplay})
	require.Error(t, srv.requireAdminScope(ctx, domain.PermissionDeadLettersReplay))

	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	require.NoError(t, srv.requireAdminScope(ctx,
		domain.PermissionDeadLettersReplay,
	))
}
