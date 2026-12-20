package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	chimw "github.com/go-chi/chi/v5/middleware"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
)

func TestAttachAuditContext_PreservesForensicValues(t *testing.T) {
	t.Parallel()

	srv := &Server{}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	req.RemoteAddr = "203.0.113.9:4321"
	longUA := strings.Repeat("U", auditUserAgentMaxBytes+16)
	req.Header.Set("User-Agent", longUA)

	traceID := trace.TraceID{1, 2, 3}
	spanID := trace.SpanID{4, 5, 6}
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID,
		SpanID:  spanID,
		Remote:  true,
	}))
	req = req.WithContext(ctx)

	var gotRemote, gotUA, gotRequestID, gotChiRequestID, gotTraceID string
	handler := chimw.RequestID(srv.attachAuditContext(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		c := r.Context()
		gotRemote = remoteIPFromContext(c)
		gotUA = userAgentFromContext(c)
		gotRequestID = requestIDFromContext(c)
		gotChiRequestID = chimw.GetReqID(c)
		gotTraceID = traceIDFromContext(c)
	})))
	handler.ServeHTTP(httptest.NewRecorder(), req)

	assert.Equal(t, "203.0.113.9", gotRemote)
	assert.Equal(t, longUA[:auditUserAgentMaxBytes], gotUA)
	require.NotEmpty(t, gotRequestID)
	assert.Equal(t, gotChiRequestID, gotRequestID)
	assert.Equal(t, traceID.String(), gotTraceID)
}

func TestAttachAuditContext_FallsBackToParentForUnsetKeys(t *testing.T) {
	t.Parallel()

	srv := &Server{}
	base := context.WithValue(t.Context(), ctxRemoteIPKey, "198.51.100.1")
	base = context.WithValue(base, ctxUserAgentKey, "parent-agent")
	base = context.WithValue(base, ctxRequestIDKey, "parent-request")
	base = context.WithValue(base, ctxTraceIDKey, "parent-trace")
	base = context.WithValue(base, ctxProjectIDKey, "proj-parent")

	req := httptest.NewRequestWithContext(base, http.MethodGet, "/", nil)
	req.RemoteAddr = "203.0.113.5:1234"
	req.Header.Set("User-Agent", "child-agent")

	var gotRemote, gotUA, gotRequestID, gotTraceID, gotProjectID string
	handler := srv.attachAuditContext(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		c := r.Context()
		gotRemote = remoteIPFromContext(c)
		gotUA = userAgentFromContext(c)
		gotRequestID = requestIDFromContext(c)
		gotTraceID = traceIDFromContext(c)
		gotProjectID = projectIDFromContext(c)
	}))
	handler.ServeHTTP(httptest.NewRecorder(), req)

	assert.Equal(t, "203.0.113.5", gotRemote)
	assert.Equal(t, "child-agent", gotUA)
	assert.Equal(t, "parent-request", gotRequestID)
	assert.Equal(t, "parent-trace", gotTraceID)
	assert.Equal(t, "proj-parent", gotProjectID)
}

func TestWithActor_PreservesParentFallbackAndCancellation(t *testing.T) {
	t.Parallel()

	parent, cancel := context.WithCancel(context.Background())
	parent = context.WithValue(parent, ctxProjectIDKey, "parent-project")
	parent = context.WithValue(parent, ctxOrgIDKey, "parent-org")
	parent = context.WithValue(parent, ctxEnvironmentIDKey, "parent-env")
	parent = context.WithValue(parent, ctxScopesKey, []string{"parent-scope"})

	ctx := withActor(parent, access.Actor{Kind: access.KindMachine, ID: "machine-1"})
	assert.Equal(t, "machine-1", actorFromContext(ctx))
	assert.Equal(t, string(access.KindMachine), actorTypeFromContext(ctx))
	assert.Equal(t, "parent-project", projectIDFromContext(ctx))
	assert.Equal(t, "parent-org", orgIDFromContext(ctx))
	assert.Equal(t, "parent-env", environmentIDFromContext(ctx))
	assert.Equal(t, []string{"parent-scope"}, scopesFromContext(ctx))

	cancel()
	require.ErrorIs(t, ctx.Err(), context.Canceled)

	full := withActor(context.Background(), access.Actor{
		Kind:          access.KindAPIKey,
		ID:            "apikey:k1",
		ProjectID:     "proj-1",
		OrgID:         "org-1",
		EnvironmentID: "env-1",
		Scopes:        []string{domain.PermissionRunsRead},
	})
	assert.Equal(t, "apikey:k1", actorFromContext(full))
	assert.Equal(t, string(access.KindAPIKey), actorTypeFromContext(full))
	assert.Equal(t, "proj-1", projectIDFromContext(full))
	assert.Equal(t, "org-1", orgIDFromContext(full))
	assert.Equal(t, "env-1", environmentIDFromContext(full))
	assert.Equal(t, []string{domain.PermissionRunsRead}, scopesFromContext(full))

	user := withActor(context.Background(), access.Actor{
		Kind:      access.KindUser,
		ID:        "user-1",
		ProjectID: "proj-1",
		Ceiling:   []string{},
	})
	assert.NotNil(t, scopesFromContext(user))
	assert.Empty(t, scopesFromContext(user))
	assert.True(t, oidcScopeClaimPresent(user))
}

func TestAPIKeyActorContext_PreservesActorKeyAndParentFallback(t *testing.T) {
	t.Parallel()

	key := &domain.APIKey{ID: "key-1"}
	parent := context.WithValue(context.Background(), ctxOrgIDKey, "parent-org")
	parent = context.WithValue(parent, ctxRemoteIPKey, "203.0.113.9")
	ctx := withAPIKeyActor(parent, access.Actor{
		Kind:          access.KindAPIKey,
		ID:            "apikey:key-1",
		ProjectID:     "proj-1",
		EnvironmentID: "env-1",
		Scopes:        []string{domain.PermissionRunsRead},
	}, key)

	assert.Equal(t, "apikey:key-1", actorFromContext(ctx))
	assert.Equal(t, string(access.KindAPIKey), actorTypeFromContext(ctx))
	assert.Equal(t, "proj-1", projectIDFromContext(ctx))
	assert.Equal(t, "parent-org", orgIDFromContext(ctx))
	assert.Equal(t, "env-1", environmentIDFromContext(ctx))
	assert.Equal(t, []string{domain.PermissionRunsRead}, scopesFromContext(ctx))
	assert.Equal(t, "key-1", apiKeyIDFromContext(ctx))
	gotKey, ok := ctx.Value(ctxAuthKeyObjKey).(*domain.APIKey)
	require.True(t, ok)
	assert.Same(t, key, gotKey)
	assert.Equal(t, "203.0.113.9", remoteIPFromContext(ctx))
}

func TestAPIKeyActorContext_ServesPrefetchValues(t *testing.T) {
	t.Parallel()

	dependencies := new(jobDependencyRead)
	node := &apiKeyActorRequestContext{Context: t.Context(), dependencies: dependencies}
	assert.Same(t, dependencies, prefetched[jobDepsCacheKey, []domain.JobDependency](node))

	quota := quotaPrefetch{projectID: "proj-1"}
	node.quotaRead = quota
	got, ok := node.Value(quotaPrefetchKey{}).(quotaPrefetch)
	require.True(t, ok)
	assert.Equal(t, quota.projectID, got.projectID)
}

func TestInternalRequestContext_PreservesFallbackAndOverrides(t *testing.T) {
	t.Parallel()

	parent := context.WithValue(context.Background(), ctxProjectIDKey, "parent-project")
	parent = context.WithValue(parent, ctxActorIDKey, "parent-actor")
	parent = context.WithValue(parent, ctxActorTypeKey, "api_key")

	empty := &internalRequestContext{Context: parent}
	assert.True(t, isInternalCaller(empty))
	assert.Equal(t, "parent-project", projectIDFromContext(empty))
	assert.Equal(t, "parent-actor", actorFromContext(empty))
	assert.Equal(t, "api_key", actorTypeFromContext(empty))

	full := &internalRequestContext{
		Context:    parent,
		projectID:  "proj-1",
		actorID:    "user-1",
		actorType:  "user",
		hasProject: true,
		hasActor:   true,
	}
	assert.True(t, isInternalCaller(full))
	assert.Equal(t, "proj-1", projectIDFromContext(full))
	assert.Equal(t, "user-1", actorFromContext(full))
	assert.Equal(t, "user", actorTypeFromContext(full))
}

func TestDatabaseScopeForMatchesDatabaseScope(t *testing.T) {
	t.Parallel()

	projectCtx := context.WithValue(t.Context(), ctxProjectIDKey, "proj-1")
	internalCtx := &internalRequestContext{Context: t.Context()}
	request := func(method, path string) *http.Request {
		return httptest.NewRequestWithContext(t.Context(), method, path, nil)
	}
	cases := []struct {
		name string
		req  *http.Request
		ctx  context.Context //nolint:containedctx // case carries the request context
	}{
		{"project", request(http.MethodGet, "/v2/jobs"), projectCtx},
		{"internal without project", request(http.MethodGet, "/v2/jobs"), internalCtx},
		{"organization prefix", request(http.MethodGet, "/v2/organizations/org-1/cost-budgets"), t.Context()},
		{"organization route outside prefix", request(http.MethodPost, "/v2/members/self-grant"), t.Context()},
		{"plain", request(http.MethodGet, "/v2/jobs"), t.Context()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			want := databaseScope(tc.req.WithContext(tc.ctx))
			got := databaseScopeFor(tc.req, tc.ctx)
			wantProject, wantScoped := store.ScopedProject(want)
			gotProject, gotScoped := store.ScopedProject(got)
			assert.Equal(t, wantScoped, gotScoped)
			assert.Equal(t, wantProject, gotProject)
			wantReason, wantPlatform := store.PlatformReasonFrom(want)
			gotReason, gotPlatform := store.PlatformReasonFrom(got)
			assert.Equal(t, wantPlatform, gotPlatform)
			assert.Equal(t, wantReason.String(), gotReason.String())
		})
	}
}

func TestAuditRequestStateCarriesAuditAndSentryFlags(t *testing.T) {
	t.Parallel()

	state := &auditRequestContext{Context: t.Context()}
	ctx := context.WithValue(t.Context(), ctxAuditRequestStateKey, state)
	assert.Same(t, state, auditRequestState(ctx))
	markRequestAudited(ctx)
	assert.True(t, state.requestAudited.Load())
	assert.Nil(t, ctx.Value(ctxRequestAuditedKey))
}

func TestAuthPrefetchPoolReleaseClearsRequestState(t *testing.T) {
	t.Parallel()

	srv := &Server{}
	pre := acquireAuthPrefetch(srv)
	pre.keyHash = "hash-1"
	pre.guess = "proj-1"
	pre.check.Blocked = true
	releaseAuthPrefetch(pre)

	reused := acquireAuthPrefetch(srv)
	t.Cleanup(func() { releaseAuthPrefetch(reused) })
	assert.Same(t, srv, reused.server)
	assert.Empty(t, reused.keyHash)
	assert.Empty(t, reused.guess)
	assert.False(t, reused.check.Blocked)
	assert.Nil(t, reused.key)
	assert.Nil(t, reused.quota)
	assert.Nil(t, reused.dependencies)
}

func TestAPIKeyRequestContext_PreservesValuesAndParent(t *testing.T) {
	t.Parallel()

	key := &domain.APIKey{ID: "key-1"}
	parent := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx := &apiKeyRequestContext{Context: parent, apiKeyID: key.ID, apiKey: key}

	assert.Equal(t, "key-1", apiKeyIDFromContext(ctx))
	got, ok := ctx.Value(ctxAuthKeyObjKey).(*domain.APIKey)
	require.True(t, ok)
	assert.Same(t, key, got)
	assert.Equal(t, "proj-1", projectIDFromContext(ctx))
	assert.Nil(t, ctx.Value(ctxActorIDKey))
}

func TestAPIKeyOrSecretAuth_PreservesAPIKeyContext(t *testing.T) {
	t.Parallel()

	const rawKey = "strait_middleware_context_key_for_testing_1"
	key := &domain.APIKey{
		ID:        "key-1",
		ProjectID: "proj-1",
		KeyHash:   hashAPIKey(rawKey),
		KeyPrefix: rawKey[:domain.APIKeyPrefixLen],
		Scopes:    []string{domain.PermissionAll},
	}
	srv := accKeyServer(t, key, &APIStoreMock{})

	var gotAPIKeyID, gotProjectID, gotActorID, gotActorType string
	var gotKey *domain.APIKey
	var gotScopes []string
	handler := srv.apiKeyOrSecretAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c := r.Context()
		gotAPIKeyID = apiKeyIDFromContext(c)
		gotKey, _ = c.Value(ctxAuthKeyObjKey).(*domain.APIKey)
		gotProjectID = projectIDFromContext(c)
		gotActorID = actorFromContext(c)
		gotActorType = actorTypeFromContext(c)
		gotScopes = scopesFromContext(c)
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/stats", nil)
	req.Header.Set("Authorization", "Bearer "+rawKey)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "key-1", gotAPIKeyID)
	require.NotNil(t, gotKey)
	assert.Equal(t, "key-1", gotKey.ID)
	assert.Equal(t, "proj-1", gotProjectID)
	assert.Equal(t, "apikey:key-1", gotActorID)
	assert.Equal(t, string(access.KindAPIKey), gotActorType)
	assert.Equal(t, []string{domain.PermissionAll}, gotScopes)
}

func TestAPIKeyOrSecretAuth_PreservesInternalSecretContext(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	var gotInternal bool
	var gotProjectID, gotActorID, gotActorType string
	handler := srv.apiKeyOrSecretAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c := r.Context()
		gotInternal = isInternalCaller(c)
		gotProjectID = projectIDFromContext(c)
		gotActorID = actorFromContext(c)
		gotActorType = actorTypeFromContext(c)
		w.WriteHeader(http.StatusNoContent)
	}))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/noop", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	req.Header.Set("X-Actor-Id", "actor-1")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	require.Equal(t, http.StatusNoContent, rec.Code)
	assert.True(t, gotInternal)
	assert.Equal(t, "proj-1", gotProjectID)
	assert.Equal(t, "actor-1", gotActorID)
	assert.Equal(t, "user", gotActorType)
}
