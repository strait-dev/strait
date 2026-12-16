package api

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"

	"strait/internal/domain"
)

const ctxRequestAuditedKey contextKey = "request_audited"

// markRequestAudited notes that the request has an audit event of its own.
// Every place that builds one calls it.
func markRequestAudited(ctx context.Context) {
	if state := auditRequestState(ctx); state != nil {
		state.requestAudited.Store(true)
		return
	}
	if audited, ok := ctx.Value(ctxRequestAuditedKey).(*atomic.Bool); ok {
		audited.Store(true)
	}
}

// managementRequestRecord is the deferred completion of one management
// request. Keeping it as a stack value avoids a per-request defer closure.
type managementRequestRecord struct {
	s       *Server
	r       *http.Request
	audited *atomic.Bool
	status  int
}

func (m *managementRequestRecord) finish() {
	m.s.recordManagementRequest(m.r, m.status, m.audited.Load())
}

// recordManagementRequests follows every request the management secret
// authenticated, so that no write it makes goes unaudited and every read of the
// API is logged.
func (s *Server) recordManagementRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var audited *atomic.Bool
		if state := auditRequestState(r.Context()); state != nil {
			audited = &state.requestAudited
		} else {
			audited = &atomic.Bool{}
			r = r.WithContext(context.WithValue(r.Context(), ctxRequestAuditedKey, audited))
		}
		wrapped, ok := w.(chimw.WrapResponseWriter)
		if !ok {
			wrapped = chimw.NewWrapResponseWriter(w, r.ProtoMajor)
		}
		// A handler that panics may have written before it did.
		record := managementRequestRecord{
			s:       s,
			r:       r,
			audited: audited,
			status:  http.StatusInternalServerError,
		}
		defer record.finish()

		next.ServeHTTP(wrapped, r)

		status := wrapped.Status()
		if status == 0 {
			status = http.StatusOK
		}
		record.status = status
	})
}

// recordManagementRequest records a write the handler did not audit itself. A
// 4xx changed nothing. After a 5xx the handler's own event may have been rolled
// back with part of the write, so the request is recorded either way.
func (s *Server) recordManagementRequest(r *http.Request, status int, audited bool) {
	ctx := context.WithoutCancel(r.Context())
	route := chiRoutePattern(r)
	switch r.Method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
	default:
		// Metrics scrapes and debug pages reach no tenant's data.
		if strings.HasPrefix(r.URL.Path, "/v1/") {
			slog.Info("management secret read",
				fieldMethod, r.Method, "route", route, fieldPath, r.URL.Path, fieldStatus, status,
				fieldProjectID, projectIDFromContext(ctx), "actor_id", actorFromContext(ctx),
				fieldRequestID, requestIDFromContext(ctx))
		}
		return
	}
	serverError := status >= http.StatusInternalServerError
	if !serverError && (status >= http.StatusBadRequest || audited) {
		return
	}
	// The caller names the project in a header or the path. Anything but an id
	// would keep the event from being stored.
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		projectID = chi.URLParam(r, "projectID")
	}
	if uuid.Validate(projectID) != nil {
		projectID = ""
	}
	ctx = context.WithValue(ctx, ctxProjectIDKey, projectID)
	s.emitAuditEventAsync(ctx, domain.AuditActionInternalSecretWrite, "route", route, map[string]any{
		fieldMethod: r.Method,
		"route":     route,
		fieldPath:   r.URL.Path,
		fieldStatus: status,
	})
}

// emitInternalSecretBypassAudit records that a project-scoped handler was
// entered via X-Internal-Secret without a project context. The audit row
// names the gate the caller skipped, the resource type and id touched, and
// (when available) the sender identity. This leaves a forensic trail when
// an internal secret is leaked: every entry into a handler that would
// normally require a project_id but was admitted via the internal-secret
// fallback produces an audit event a SOC reviewer can correlate.
//
// Callers should invoke this helper IMMEDIATELY after the
// `if projectID == "" && !isInternalCaller(ctx)` short-circuit guard has
// been crossed by an internal caller, i.e. when projectID is empty AND
// isInternalCaller(ctx) is true. The helper itself does not re-check that
// invariant; it records whatever the call site says happened.
//
// gate is a short stable identifier ("batch_enable_jobs",
// "send_event") naming the project-match check that was skipped.
// resourceType / resourceID identify the touched resource (use empty
// string when no specific resource id is available).
func (s *Server) emitInternalSecretBypassAudit(ctx context.Context, gate, handler, resourceType, resourceID string) {
	s.emitInternalSecretBypassAuditFor(ctx, "", gate, handler, resourceType, resourceID)
}

func (s *Server) emitInternalSecretBypassAuditFor(ctx context.Context, projectID, gate, handler, resourceType, resourceID string) {
	caller := bypassCallerLabel(ctx)
	// Use the async emitter: it runs on a background context with retries and a
	// dead-letter fallback. The previous synchronous emit forwarded the live
	// request context, so a client disconnect or transient DB error silently
	// dropped this security-relevant audit row, exactly the forensic trail this
	// helper exists to guarantee.
	s.emitAuditEventAsyncForProject(ctx, projectID, domain.AuditActionInternalSecretBypass, resourceType, resourceID, map[string]any{
		"gate":    gate,
		"caller":  caller,
		"handler": handler,
	})
}

// auditContextWithProject puts projectID on the context so an audit event names
// that project even when the caller's own project is already set. Callers that
// only want a fallback for a projectless request use auditContextInOrg.
func auditContextWithProject(ctx context.Context, projectID string) context.Context {
	if projectID == "" {
		return ctx
	}
	return context.WithValue(ctx, ctxProjectIDKey, projectID)
}

func (s *Server) emitInternalSecretBypassAuditForProject(ctx context.Context, projectID, gate, handler, resourceType, resourceID string) {
	s.emitInternalSecretBypassAuditFor(ctx, projectID, gate, handler, resourceType, resourceID)
}

// emitInternalSecretBypassAuditIfProjectless records successful authorization
// fallthroughs where the internal secret reached a project-owned resource
// without an API-key project context.
func (s *Server) emitInternalSecretBypassAuditIfProjectless(ctx context.Context, projectID, gate, handler, resourceType, resourceID string) {
	if projectIDFromContext(ctx) != "" || !isInternalCaller(ctx) {
		return
	}
	s.emitInternalSecretBypassAuditForProject(ctx, projectID, gate, handler, resourceType, resourceID)
}

// bypassCallerLabel returns the most specific identity available for an
// internal-secret bypass. By contract this is only called once the caller has
// crossed the internal-secret guard with an empty project context, so exactly
// two outcomes are reachable:
//  1. The authenticated actor id (user or api-key) when present.
//  2. "internal_secret": only the X-Internal-Secret marker is set.
//
// The previously documented "api-key:<project_id>" and "unknown" branches were
// unreachable: every call site requires projectIDFromContext == "" and
// isInternalCaller == true, so a non-empty project id or a non-internal caller
// never reaches here.
func bypassCallerLabel(ctx context.Context) string {
	if id := actorFromContext(ctx); id != "" {
		return id
	}
	return fieldInternalSecret
}
