package api

import (
	"context"
	"net/http"

	"github.com/getsentry/sentry-go"
	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/telemetry"
)

// sentryScope enriches the request-specific hub created by sentryhttp.
func (s *Server) sentryScope(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.configureHTTPSentryScope(r)
		next.ServeHTTP(w, r)
	})
}

// serveAuthenticated serves a request whose caller has been established. It puts
// the caller's database scope on the context and tags the error report scope.
//
//nolint:contextcheck,nolintlint // the request passed in carries the context.
func (s *Server) serveAuthenticated(next http.Handler, w http.ResponseWriter, r *http.Request) {
	r = s.prefetchPersonTrigger(r.WithContext(databaseScope(r)))
	s.configureHTTPSentryScope(r)
	next.ServeHTTP(w, r)
}

func (s *Server) configureHTTPSentryScope(r *http.Request) {
	// The scope only labels events. With Sentry off none is ever built, and the
	// hub stays on the request for the trace metadata it stamps on runs.
	if !telemetry.SentryEnabled() {
		return
	}
	hub := sentry.GetHubFromContext(r.Context())
	if hub == nil {
		return
	}
	hub.ConfigureScope(func(scope *sentry.Scope) {
		applyHTTPSentryScope(scope, r, s.sentryHTTPMetadata())
	})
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
	telemetry.ApplySentryTags(scope, sentryHTTPContextTags(r, meta))
	if actorID := actorFromContext(r.Context()); actorID != "" {
		scope.SetUser(sentry.User{
			ID: actorID,
			Data: map[string]string{
				"actor_type":   actorTypeFromContext(r.Context()),
				fieldProjectID: projectIDFromContext(r.Context()),
			},
		})
	}
	scope.SetContext("http.request", sentry.Context{
		fieldMethod:    r.Method,
		fieldPath:      r.URL.Path,
		"route":        chiRoutePattern(r),
		fieldRequestID: requestIDFromContext(r.Context()),
	})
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
	if requestID := requestIDFromContext(ctx); requestID != "" {
		tags[telemetry.TagRequestID] = requestID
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
	if actorID := actorFromContext(ctx); actorID != "" {
		tags[telemetry.TagActorID] = actorID
	}
	if actorType := actorTypeFromContext(ctx); actorType != "" {
		tags[telemetry.TagActorType] = actorType
	}
	if traceID, spanID := otelTraceIDs(ctx); traceID != "" {
		tags[telemetry.TagTraceID] = traceID
		if spanID != "" {
			tags[telemetry.TagSpanID] = spanID
		}
	}
	if runID, _ := ctx.Value(ctxRunIDKey).(string); runID != "" {
		tags[telemetry.TagRunID] = runID
	}
	return tags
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
