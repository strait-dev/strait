package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// API Key tests.

func TestRequirePermission_APIKey_AllowsWildcard_ACC098(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsWrite)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	ctx := context.WithValue(r.Context(), ctxScopesKey, []string{"*"})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	r = r.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestRequirePermission_APIKey_AllowsMatchingScope(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsRead)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	ctx := context.WithValue(r.Context(), ctxScopesKey, []string{domain.PermissionJobsRead})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	r = r.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestRequirePermission_APIKey_BlocksMissingScope(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsWrite)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	ctx := context.WithValue(r.Context(), ctxScopesKey, []string{domain.PermissionJobsRead})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	r = r.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusForbidden,
		w.Code)
}

func TestRequirePermission_APIKey_EmptyScopesDenied(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsWrite)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	ctx := context.WithValue(r.Context(), ctxScopesKey, []string{})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	r = r.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusForbidden,
		w.Code)
}

func TestRequirePermission_APIKey_NilScopesDenied(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsWrite)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	// A key with no scope list is not the management secret.
	ctx := context.WithValue(r.Context(), ctxActorTypeKey, "api_key")
	r = r.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusForbidden,
		w.Code)
}

func TestRequirePermission_APIKey_MultipleScopesWithMatch(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	handler := srv.requirePermission(domain.PermissionRunsRead)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	ctx := context.WithValue(r.Context(), ctxScopesKey, []string{domain.PermissionJobsRead, domain.PermissionRunsRead})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	r = r.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK,
		w.Code)
}

// Internal secret tests.

func TestRequirePermission_InternalSecret_AllowsAll(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsWrite)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	r = r.WithContext(context.WithValue(r.Context(), ctxInternalCallerKey, true))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestRequirePermission_InternalSecret_WithActorHeaders(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsWrite)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// Internal secret with actor headers (for audit); should still pass
	// because scopes are nil (shortcut fires before actor type check).
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	ctx := context.WithValue(r.Context(), ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxActorIDKey, "user-1")
	ctx = context.WithValue(ctx, ctxInternalCallerKey, true)
	r = r.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK,
		w.Code)
}

// Unknown actor type.

func TestRequirePermission_UnknownActorType_Rejected_ACC107(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsRead)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	// Must set scopes so the nil-scopes shortcut doesn't fire.
	ctx := context.WithValue(r.Context(), ctxScopesKey, []string{"*"})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "bogus")
	r = r.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusForbidden,
		w.Code)
}

// User permission tests.

func userCtx(r *http.Request, projectID, userID string) *http.Request {
	ctx := context.WithValue(r.Context(), ctxScopesKey, []string{}) // non-nil, empty = DB permission path
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxProjectIDKey, projectID)
	ctx = context.WithValue(ctx, ctxActorIDKey, userID)
	return r.WithContext(ctx)
}

func TestRequirePermission_User_WithMatchingPermission(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetUserPermissionsFunc = func(_ context.Context, _, _ string) ([]string, error) {
		return []string{domain.PermissionJobsRead, domain.PermissionJobsWrite}, nil
	}
	srv := newTestServer(t, ms, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsRead)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := userCtx(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil), "proj-1", "user-1")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestRequirePermission_User_OIDCScopesDoNotBypassProjectRBAC_ACC081(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetUserPermissionsFunc = func(_ context.Context, _, _ string) ([]string, error) {
		return []string{domain.PermissionJobsRead}, nil
	}
	srv := newTestServer(t, ms, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsWrite)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	ctx := context.WithValue(r.Context(), ctxScopesKey, []string{domain.PermissionJobsWrite})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "user-1")
	r = r.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusForbidden,
		w.Code)
}

func TestRequirePermission_User_OIDCScopesAndProjectRBACBothRequired(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetUserPermissionsFunc = func(_ context.Context, _, _ string) ([]string, error) {
		return []string{domain.PermissionJobsWrite}, nil
	}
	srv := newTestServer(t, ms, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsWrite)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	ctx := context.WithValue(r.Context(), ctxScopesKey, []string{domain.PermissionJobsWrite})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "user-1")
	r = r.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestRequirePermission_User_MissingPermission(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetUserPermissionsFunc = func(_ context.Context, _, _ string) ([]string, error) {
		return []string{domain.PermissionJobsRead}, nil
	}
	srv := newTestServer(t, ms, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsWrite)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := userCtx(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil), "proj-1", "user-1")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusForbidden,
		w.Code)
}

func TestRequirePermission_User_MissingResourcePolicyDoesNotGrantAccess(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetUserPermissionsFunc = func(_ context.Context, _, _ string) ([]string, error) {
		return []string{domain.PermissionJobsRead}, nil
	}
	ms.GetResourcePoliciesFunc = func(_ context.Context, projectID, resourceType, resourceID, userID string) ([]string, error) {
		require.False(t, projectID !=
			"proj-1" || resourceType !=
			"job" ||
			resourceID !=
				"job-1" || userID !=
			"user-1")

		return nil, nil
	}
	srv := newTestServer(t, ms, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsWrite)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := userCtx(httptest.NewRequestWithContext(t.Context(), http.MethodPatch, "/v2/jobs/job-1", nil), "proj-1", "user-1")
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("job_id", "job-1")
	req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, rctx))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, http.StatusForbidden,
		w.Code)
	require.Len(t,
		ms.GetResourcePoliciesCalls(),
		1)
}

func TestRequirePermission_User_ExplicitResourcePolicyGrantsAccess_ACC116(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetUserPermissionsFunc = func(_ context.Context, _, _ string) ([]string, error) {
		return []string{domain.PermissionJobsRead}, nil
	}
	ms.GetResourcePoliciesFunc = func(context.Context, string, string, string, string) ([]string, error) {
		return []string{domain.PermissionJobsWrite}, nil
	}
	srv := newTestServer(t, ms, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsWrite)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := userCtx(httptest.NewRequestWithContext(t.Context(), http.MethodPatch, "/v2/jobs/job-1", nil), "proj-1", "user-1")
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("job_id", "job-1")
	req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, rctx))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestRequirePermission_User_NoRole(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetUserPermissionsFunc = func(_ context.Context, _, _ string) ([]string, error) {
		return nil, nil
	}
	srv := newTestServer(t, ms, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsRead)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := userCtx(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil), "proj-1", "user-1")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusForbidden,
		w.Code)
}

func TestRequirePermission_User_DBError_ACC104(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetUserPermissionsFunc = func(_ context.Context, _, _ string) ([]string, error) {
		return nil, context.DeadlineExceeded
	}
	srv := newTestServer(t, ms, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsRead)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := userCtx(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil), "proj-1", "user-1")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
}

func TestRequirePermission_User_MissingProjectContext(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsRead)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	ctx := context.WithValue(r.Context(), ctxScopesKey, []string{}) // non-nil, empty = DB path
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxActorIDKey, "user-1")
	// No project ID
	r = r.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusForbidden,
		w.Code)
}

func TestRequirePermission_User_CacheHit_ACC106(t *testing.T) {
	t.Parallel()

	var callCount atomic.Int32
	ms := &APIStoreMock{}
	ms.GetUserPermissionsFunc = func(_ context.Context, _, _ string) ([]string, error) {
		callCount.Add(1)
		return []string{domain.PermissionJobsRead}, nil
	}
	srv := newTestServer(t, ms, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsRead)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	makeReq := func() *httptest.ResponseRecorder {
		r := userCtx(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil), "proj-1", "user-1")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}

	// First call: cache miss, hits DB
	w1 := makeReq()
	require.Equal(t, http.StatusOK,
		w1.Code)
	require.EqualValues(t, 1, callCount.
		Load())

	// Second call: cache hit, no DB call
	w2 := makeReq()
	require.Equal(t, http.StatusOK,
		w2.Code)
	require.EqualValues(t, 1, callCount.
		Load())
}

func TestRequirePermission_User_MissingActorID(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsRead)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	ctx := context.WithValue(r.Context(), ctxScopesKey, []string{"*"})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	// Deliberately NO actorID.
	r = r.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusForbidden,
		w.Code)
}

func TestRequirePermission_User_WildcardPermission_ACC105(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetUserPermissionsFunc = func(_ context.Context, _, _ string) ([]string, error) {
		return []string{"*"}, nil
	}
	srv := newTestServer(t, ms, nil, nil)

	// User with wildcard should access ANY scope.
	for _, scope := range []string{domain.PermissionJobsWrite, domain.PermissionRBACManage, domain.PermissionSecretsWrite, "anything"} {
		handler := srv.requirePermission(scope)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))

		r := userCtx(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil), "proj-1", "user-1")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		require.Equal(t, http.StatusOK,
			w.Code)
	}
}

func TestRequirePermission_User_CacheInvalidationReloads(t *testing.T) {
	t.Parallel()

	var callCount atomic.Int32
	ms := &APIStoreMock{}
	ms.GetUserPermissionsFunc = func(_ context.Context, _, _ string) ([]string, error) {
		callCount.Add(1)
		return []string{domain.PermissionJobsRead}, nil
	}
	srv := newTestServer(t, ms, nil, nil)
	handler := srv.requirePermission(domain.PermissionJobsRead)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	makeReq := func() {
		r := userCtx(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil), "proj-1", "user-1")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		require.Equal(t, http.StatusOK,
			w.Code)
	}

	// First call populates cache.
	makeReq()
	require.EqualValues(t, 1, callCount.
		Load())

	// Invalidate cache.
	srv.permCache.Invalidate("proj-1", "user-1")

	// Next call should hit DB again.
	makeReq()
	require.EqualValues(t, 2, callCount.
		Load())
}

func TestRequirePermission_ChainedMiddleware(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetUserPermissionsFunc = func(_ context.Context, _, _ string) ([]string, error) {
		return []string{domain.PermissionJobsRead}, nil // Has read but NOT write.
	}
	srv := newTestServer(t, ms, nil, nil)

	// Chain: first requires read (pass), second requires write (fail).
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	chained := srv.requirePermission(domain.PermissionJobsRead)(
		srv.requirePermission(domain.PermissionJobsWrite)(inner),
	)

	r := userCtx(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil), "proj-1", "user-1")
	w := httptest.NewRecorder()
	chained.ServeHTTP(w, r)
	require.Equal(t, http.StatusForbidden,
		w.Code)
}

func TestRequirePermission_User_TokenScopesEnforced(t *testing.T) {
	t.Parallel()

	// When a user has explicit token scopes (from OAuth consent), those
	// scopes are enforced directly; the DB permission lookup is skipped.
	// This is the principle of least privilege: the token restricts what
	// the user can do, even if their database role would allow more.
	srv := newTestServer(t, &APIStoreMock{}, nil, nil)

	handler := srv.requirePermission(domain.PermissionJobsWrite)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	ctx := context.WithValue(r.Context(), ctxScopesKey, []string{domain.PermissionJobsRead}) // only read
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "user-1")
	r = r.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusForbidden,
		w.Code)

	// Token only has jobs:read, so jobs:write should be denied.
}

func TestRequirePermission_User_EmptyTokenScopesDenyEvenWithProjectRBAC(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	ms.GetUserPermissionsFunc = func(_ context.Context, _, _ string) ([]string, error) {
		return []string{domain.PermissionJobsRead}, nil
	}
	srv := newTestServer(t, ms, nil, nil)

	handler := srv.requirePermission(domain.PermissionJobsRead)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	ctx := context.WithValue(req.Context(), ctxScopesKey, []string{})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "user-1")
	ctx = context.WithValue(ctx, ctxOIDCScopeClaimPresentKey, true)
	req = req.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, http.StatusForbidden,
		w.Code)
	require.Empty(t,
		ms.GetUserPermissionsCalls(),
	)
}

func TestRequirePermission_User_TokenScopesAllow(t *testing.T) {
	t.Parallel()

	// When the token scope and the project role both include the required
	// permission, allow through.
	ms := &APIStoreMock{}
	ms.GetUserPermissionsFunc = func(_ context.Context, _, _ string) ([]string, error) {
		return []string{domain.PermissionJobsRead}, nil
	}
	srv := newTestServer(t, ms, nil, nil)

	handler := srv.requirePermission(domain.PermissionJobsRead)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	ctx := context.WithValue(r.Context(), ctxScopesKey, []string{domain.PermissionJobsRead, domain.PermissionRunsRead})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "user-1")
	r = r.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK,
		w.Code)
}
