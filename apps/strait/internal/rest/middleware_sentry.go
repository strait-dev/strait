package rest

import (
	"context"
	"net/http"

	"github.com/getsentry/sentry-go"
	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/telemetry"
)

// ctxSentryHTTPAppliedKey marks a request whose base Sentry scope is already
// attached, so the post-auth enrichment does not repeat SetRequest and every
// baseline tag.
const ctxSentryHTTPAppliedKey contextKey = "sentry_http_applied"

// sentryScope enriches the request-specific hub created by sentryhttp.
func (s *Server) sentryScope(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.configureHTTPSentryScope(r) {
			if state := auditRequestState(r.Context()); state != nil {
				state.sentryHTTPApplied.Store(true)
			} else {
				r = r.WithContext(context.WithValue(r.Context(), ctxSentryHTTPAppliedKey, true))
			}
		}
		next.ServeHTTP(w, r)
	})
}

// serveAuthenticated serves a request whose caller has been established. It puts
// the caller's database scope on the context and tags the error report scope.
//
//nolint:contextcheck,nolintlint // the request passed in carries the context.
func (s *Server) serveAuthenticated(next http.Handler, w http.ResponseWriter, r *http.Request) {
	r = r.WithContext(databaseScope(r))
	s.finishAuthenticated(next, w, r)
}

// serveAuthenticatedContext is serveAuthenticated for a caller that built its
// authenticated context node without copying the request yet. One request copy
// is made here instead of one in the caller and another for the database scope.
//
//nolint:contextcheck,revive // the context passed in wraps r.Context and inherits cancellation.
func (s *Server) serveAuthenticatedContext(next http.Handler, w http.ResponseWriter, r *http.Request, ctx context.Context) {
	r = r.WithContext(databaseScopeFor(r, ctx))
	s.finishAuthenticated(next, w, r)
}

func (s *Server) finishAuthenticated(next http.Handler, w http.ResponseWriter, r *http.Request) {
	r = s.prefetchPersonTrigger(r)
	if sentryHTTPApplied(r.Context()) {
		s.enrichHTTPSentryScope(r)
	} else {
		s.configureHTTPSentryScope(r)
	}
	next.ServeHTTP(w, r)
}

// sentryHTTPApplied reports whether the base request scope was already applied.
// The audit node carries the flag for the normal chain; the context key remains
// for callers that invoke sentryScope without attachAuditContext.
func sentryHTTPApplied(ctx context.Context) bool {
	if applied, _ := ctx.Value(ctxSentryHTTPAppliedKey).(bool); applied {
		return true
	}
	state := auditRequestState(ctx)
	return state != nil && state.sentryHTTPApplied.Load()
}

// configureHTTPSentryScope labels the request hub and reports whether it was
// found and configured.
func (s *Server) configureHTTPSentryScope(r *http.Request) bool {
	// The scope only labels events. With Sentry off none is ever built, and the
	// hub stays on the request for the trace metadata it stamps on runs.
	if !telemetry.SentryEnabled() {
		return false
	}
	scope := sentryRequestScope(r)
	if scope == nil {
		return false
	}
	applyHTTPSentryScope(scope, r, s.sentryHTTPMetadata())
	return true
}

// enrichHTTPSentryScope adds the tags that authentication makes available to a
// hub whose base scope was already applied. SetRequest clones the request
// headers and is the most expensive part of applyHTTPSentryScope, so it runs
// once.
func (s *Server) enrichHTTPSentryScope(r *http.Request) {
	if !telemetry.SentryEnabled() {
		return
	}
	scope := sentryRequestScope(r)
	if scope == nil {
		return
	}
	applyHTTPSentryAuthTags(scope, r)
}

// sentryRequestScope returns the scope of the request's hub without allocating
// a ConfigureScope closure. A hub without a scope has nothing to configure.
func sentryRequestScope(r *http.Request) *sentry.Scope {
	hub := sentry.GetHubFromContext(r.Context())
	if hub == nil {
		return nil
	}
	return hub.Scope()
}

type sentryHTTPMetadata struct {
	mode    string
	region  string
	version string
}

func (s *Server) sentryHTTPMetadata() sentryHTTPMetadata {
	meta := sentryHTTPMetadata{
		version: s.version,
	}
	if s.config != nil {
		meta.mode = s.config.Mode
		meta.region = s.config.DefaultRegion
	}
	return meta
}

func applyHTTPSentryScope(scope *sentry.Scope, r *http.Request, meta sentryHTTPMetadata) {
	scope.SetRequest(r)
	ctx := r.Context()
	route := chiRoutePattern(r)
	requestID := requestIDFromContext(ctx)
	traceID, spanID := otelTraceIDs(ctx)
	applyHTTPSentryHTTPTags(scope, r, meta, route, requestID, traceID, spanID)
	applyHTTPSentryAuthTags(scope, r)
	scope.SetContext("http.request", sentry.Context{
		fieldMethod:    r.Method,
		fieldPath:      r.URL.Path,
		"route":        route,
		fieldRequestID: requestID,
	})
}

// applyHTTPSentryHTTPTags sets the baseline tags of an HTTP request directly on
// the scope, without building a map per request.
func applyHTTPSentryHTTPTags(scope *sentry.Scope, r *http.Request, meta sentryHTTPMetadata, route, requestID, traceID, spanID string) {
	telemetry.ApplySentryRuntimeScope(scope, telemetry.SentryRuntime{
		Subsystem: telemetry.SubsystemAPI,
		Mode:      meta.mode,
		Region:    meta.region,
		Version:   meta.version,
	})
	telemetry.SetSentryTag(scope, telemetry.TagMethod, normalizeRequestMethod(r.Method))
	if route != "" {
		telemetry.SetSentryTag(scope, telemetry.TagRoute, route)
	} else {
		telemetry.SetSentryTag(scope, telemetry.TagRoute, unmatchedRoute)
	}
	if requestID != "" {
		telemetry.SetSentryTag(scope, telemetry.TagRequestID, requestID)
	}
	if traceID != "" {
		telemetry.SetSentryTag(scope, telemetry.TagTraceID, traceID)
		if spanID != "" {
			telemetry.SetSentryTag(scope, telemetry.TagSpanID, spanID)
		}
	}
}

func sentryHTTPContextTags(r *http.Request, meta sentryHTTPMetadata) map[telemetry.SentryTag]string {
	ctx := r.Context()
	tags := telemetry.RequiredSentryTags(
		telemetry.SubsystemAPI,
		meta.mode,
		meta.region,
		meta.version,
	)
	tags[telemetry.TagMethod] = normalizeRequestMethod(r.Method)
	if route := chiRoutePattern(r); route != "" {
		tags[telemetry.TagRoute] = route
	} else {
		tags[telemetry.TagRoute] = unmatchedRoute
	}
	requestID := requestIDFromContext(ctx)
	if requestID != "" {
		tags[telemetry.TagRequestID] = requestID
	}
	if traceID, spanID := otelTraceIDs(ctx); traceID != "" {
		tags[telemetry.TagTraceID] = traceID
		if spanID != "" {
			tags[telemetry.TagSpanID] = spanID
		}
	}
	if projectID := projectIDFromContext(ctx); projectID != "" {
		tags[telemetry.TagProjectID] = projectID
	}
	if orgID := orgIDFromContext(ctx); orgID != "" {
		tags[telemetry.TagOrgID] = orgID
	}
	if environmentID := environmentIDFromContext(ctx); environmentID != "" {
		tags[telemetry.TagEnvironmentID] = environmentID
	}
	if runID, _ := ctx.Value(ctxRunIDKey).(string); runID != "" {
		tags[telemetry.TagRunID] = runID
	}
	if actorID := actorFromContext(ctx); actorID != "" {
		tags[telemetry.TagActorID] = actorID
		if actorType := actorTypeFromContext(ctx); actorType != "" {
			tags[telemetry.TagActorType] = actorType
		}
	}
	return tags
}

// applyHTTPSentryAuthTags adds the caller and project tags that may become
// known after authentication, and the user on the scope.
func applyHTTPSentryAuthTags(scope *sentry.Scope, r *http.Request) {
	ctx := r.Context()
	projectID := projectIDFromContext(ctx)
	if projectID != "" {
		telemetry.SetSentryTag(scope, telemetry.TagProjectID, projectID)
	}
	if orgID := orgIDFromContext(ctx); orgID != "" {
		telemetry.SetSentryTag(scope, telemetry.TagOrgID, orgID)
	}
	if environmentID := environmentIDFromContext(ctx); environmentID != "" {
		telemetry.SetSentryTag(scope, telemetry.TagEnvironmentID, environmentID)
	}
	if runID, _ := ctx.Value(ctxRunIDKey).(string); runID != "" {
		telemetry.SetSentryTag(scope, telemetry.TagRunID, runID)
	}
	actorID := actorFromContext(ctx)
	if actorID == "" {
		return
	}
	actorType := actorTypeFromContext(ctx)
	telemetry.SetSentryTag(scope, telemetry.TagActorID, actorID)
	if actorType != "" {
		telemetry.SetSentryTag(scope, telemetry.TagActorType, actorType)
	}
	scope.SetUser(sentry.User{
		ID: actorID,
		Data: map[string]string{
			"actor_type":   actorType,
			fieldProjectID: projectID,
		},
	})
}

func actorTypeFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(ctxActorTypeKey).(string); ok {
		return v
	}
	return ""
}

func chiRoutePattern(r *http.Request) string {
	if r == nil {
		return ""
	}
	if routeCtx := chi.RouteContext(r.Context()); routeCtx != nil {
		return routeCtx.RoutePattern()
	}
	return ""
}

func otelTraceIDs(ctx context.Context) (traceHex, spanHex string) {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return "", ""
	}
	traceID := sc.TraceID()
	if !traceID.IsValid() {
		return "", ""
	}
	spanID := sc.SpanID()
	if !spanID.IsValid() {
		return traceID.String(), ""
	}
	return traceID.String(), spanID.String()
}
