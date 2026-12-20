//nolint:testifylint // handler assertions run inside HTTP handlers
package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/getsentry/sentry-go"
	sentryhttp "github.com/getsentry/sentry-go/http"
	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

func TestHTTPSentryScope_AttachesActorProjectRouteAndTrace_REST102(t *testing.T) {
	t.Parallel()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/runs/run-1", nil)
	routeCtx := chi.NewRouteContext()
	routeCtx.RoutePatterns = []string{"/v2", "/runs/{run_id}"}
	ctx := context.WithValue(req.Context(), chi.RouteCtxKey, routeCtx)
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxOrgIDKey, "org-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "user-1")
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxRequestIDKey, "req-1")
	traceID := trace.TraceID{1, 2, 3}
	spanID := trace.SpanID{4, 5, 6}
	ctx = trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID,
		SpanID:  spanID,
		Remote:  true,
	}))
	req = req.WithContext(ctx)

	scope := sentry.NewScope()
	applyHTTPSentryScope(scope, req, sentryHTTPMetadata{
		mode:    "all",
		region:  "iad",
		version: "test-version",
	})
	event := scope.ApplyToEvent(&sentry.Event{}, nil, nil)
	require.NotNil(t, event)

	wantTags := map[string]string{
		"project_id":     "proj-1",
		"org_id":         "org-1",
		"environment_id": "env-1",
		"actor_id":       "user-1",
		"actor_type":     "user",
		"request_id":     "req-1",
		"method":         http.MethodPost,
		"route":          "/v2/runs/{run_id}",
		"subsystem":      "api",
		"mode":           "all",
		"region":         "iad",
		"version":        "test-version",
		"trace_id":       traceID.String(),
		"span_id":        spanID.String(),
	}
	for key, want := range wantTags {
		require.Equal(t, want, event.
			Tags[key])
	}
	require.Equal(t, "user-1",
		event.User.ID)
	require.Equal(t, "/v2/runs/{run_id}",
		event.Contexts["http.request"]["route"])
}

func TestHTTPSentryScope_AnonymousRequestKeepsRouteAndMethod(t *testing.T) {
	t.Parallel()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil)
	routeCtx := chi.NewRouteContext()
	routeCtx.RoutePatterns = []string{"/health"}
	req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, routeCtx))

	scope := sentry.NewScope()
	applyHTTPSentryScope(scope, req, sentryHTTPMetadata{})
	event := scope.ApplyToEvent(&sentry.Event{}, nil, nil)
	require.NotNil(t, event)
	require.Equal(t, http.MethodGet,
		event.Tags["method"])
	require.Equal(t, "/health",
		event.Tags["route"])
	require.Empty(t, event.
		User.ID)
}

func TestHTTPSentryScope_EnrichmentPreservesBaseAndAddsActorTags(t *testing.T) {
	t.Parallel()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/runs/run-1", nil)
	routeCtx := chi.NewRouteContext()
	routeCtx.RoutePatterns = []string{"/v2", "/runs/{run_id}"}
	ctx := context.WithValue(req.Context(), chi.RouteCtxKey, routeCtx)
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxOrgIDKey, "org-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "user-1")
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxRequestIDKey, "req-1")
	ctx = context.WithValue(ctx, ctxRunIDKey, "run-9")
	scope := sentry.NewScope()
	hub := sentry.NewHub(nil, scope)
	ctx = sentry.SetHubOnContext(ctx, hub)
	req = req.WithContext(ctx)

	srv := &Server{}
	srv.enrichHTTPSentryScope(req)

	event := scope.ApplyToEvent(&sentry.Event{}, nil, nil)
	require.NotNil(t, event)
	wantTags := map[string]string{
		"project_id":     "proj-1",
		"org_id":         "org-1",
		"environment_id": "env-1",
		"run_id":         "run-9",
		"actor_id":       "user-1",
		"actor_type":     "user",
	}
	for key, want := range wantTags {
		require.Equal(t, want, event.Tags[key])
	}
	require.Equal(t, "user-1", event.User.ID)
	require.Equal(t, "user", event.User.Data["actor_type"])
	require.Equal(t, "proj-1", event.User.Data["project_id"])
}

func TestSentryScopeReusesAuditRequestState(t *testing.T) {
	t.Parallel()

	state := &auditRequestContext{Context: t.Context()}
	ctx := context.WithValue(t.Context(), ctxAuditRequestStateKey, state)
	hub := sentry.NewHub(nil, sentry.NewScope())
	ctx = sentry.SetHubOnContext(ctx, hub)
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v2/stats", nil)

	srv := &Server{}
	called := false
	handler := srv.sentryScope(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		called = true
		require.True(t, state.sentryHTTPApplied.Load())
		require.True(t, sentryHTTPApplied(r.Context()))
		_, legacy := r.Context().Value(ctxSentryHTTPAppliedKey).(bool)
		require.False(t, legacy)
	}))
	handler.ServeHTTP(httptest.NewRecorder(), req)
	require.True(t, called)
}

func TestSentryHTTPMiddlewareCreatesIsolatedHub(t *testing.T) {
	t.Parallel()

	srv := &Server{}
	sentryHandler := sentryhttp.New(sentryhttp.Options{})
	var firstHub, secondHub *sentry.Hub
	handler := sentryHandler.Handle(srv.sentryScope(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		hub := sentry.GetHubFromContext(r.Context())
		assert.NotNil(t, hub)

		if firstHub == nil {
			firstHub = hub
			return
		}
		secondHub = hub
	})))

	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/a", nil))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/b", nil))
	require.False(t, firstHub ==
		nil || secondHub ==
		nil)
	require.NotEqual(t, secondHub,
		firstHub)
}
