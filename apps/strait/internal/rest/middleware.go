package rest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"mime"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/httprate"
	"go.opentelemetry.io/otel/attribute"
	oteltrace "go.opentelemetry.io/otel/trace"

	"strait/internal/access"
	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/ratelimit"
	"strait/internal/store"
	"strait/internal/telemetry"
)

const (
	ctxProjectIDKey             contextKey = "project_id"
	ctxOrgIDKey                 contextKey = "org_id"
	ctxEnvironmentIDKey         contextKey = "environment_id"
	ctxScopesKey                contextKey = "scopes"
	ctxAPIKeyIDKey              contextKey = "api_key_id"
	ctxActorIDKey               contextKey = "actor_id"
	ctxActorTypeKey             contextKey = "actor_type" // "user" or "api_key"
	ctxAuthKeyObjKey            contextKey = "api_key_obj"
	ctxOIDCScopeClaimPresentKey contextKey = "oidc_scope_claim_present"
	ctxTxCompletionHooksKey     contextKey = "tx_completion_hooks"
	ctxAuditRequestStateKey     contextKey = "audit_request_state"
	// ctxStreamTokenKeyIDKey is the id of the API key that asked for the stream token of the request.
	ctxStreamTokenKeyIDKey contextKey = "stream_token_key_id"
	// ctxStreamTokenPersonKey is the streamPerson who asked for the stream token of the request.
	ctxStreamTokenPersonKey contextKey = "stream_token_person"
	// ctxSessionIDKey is the dashboard session of the person.
	ctxSessionIDKey contextKey = "session_id"
)

// ctxInternalCallerKey is set to true by internalSecretAuth after the
// X-Internal-Secret header passes constant-time comparison. It is the
// authoritative signal that a request was authenticated via the internal
// secret, unlike nil scopes, which is also true for unauthenticated
// requests that never reached any auth middleware.
const ctxInternalCallerKey contextKey = "internal_caller"

// Forensic metadata propagated through request context into audit events.
const (
	ctxRemoteIPKey  contextKey = "remote_ip"
	ctxUserAgentKey contextKey = "user_agent"
	ctxRequestIDKey contextKey = "request_id"
	ctxTraceIDKey   contextKey = "trace_id"
)

// attrRequestID is the OTel span attribute key for the per-request ID. We
// use a vendor-namespaced key rather than `http.request_id` to avoid
// colliding with the OTel HTTP semantic conventions
// (https://opentelemetry.io/docs/specs/semconv/http/) if and when an
// official `http.request.id` attribute graduates from incubating status.
const attrRequestID = "strait.request_id"

// auditUserAgentMaxBytes caps the user agent string stored on each audit
// event. Real-world UAs are typically <200 chars; anything longer is
// almost certainly probing or pathological.
const (
	auditUserAgentMaxBytes        = 2048
	successRequestLogSampleModulo = 100
	requestLogMaxPathBytes        = 1024
	requestLogMaxQueryBytes       = 2048
	requestLogMaxUserAgentBytes   = 512
	requestLogMaxMethodBytes      = 32
)

// apiVersion is the current API version returned in response headers.
const apiVersion = "v1"

// requireJSONAccept returns 406 Not Acceptable if the client explicitly
// requests a content type the API cannot serve. Allows application/json,
// application/*, */*, and empty (default).
func requireJSONAccept(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		accept := r.Header.Get("Accept")
		if !acceptsJSONResponse(accept) {
			respondError(w, r, http.StatusNotAcceptable, "this API only serves application/json")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func acceptsJSONResponse(accept string) bool {
	if acceptsDefaultAPIResponseMediaType(accept) {
		return true
	}
	if accept == mediaTypeJSON {
		return true
	}
	for accept != "" {
		part := accept
		if comma := strings.IndexByte(accept, ','); comma >= 0 {
			part = accept[:comma]
			accept = accept[comma+1:]
		} else {
			accept = ""
		}
		if semi := strings.IndexByte(part, ';'); semi >= 0 {
			part = part[:semi]
		}
		switch strings.TrimSpace(part) {
		case mediaTypeJSON, "application/*", mediaTypeNDJSON, mediaTypeCSV, "*/*":
			return true
		}
	}
	return false
}

func acceptsDefaultAPIResponseMediaType(accept string) bool {
	return accept == "" || accept == "*/*"
}

// requireJSONContentType returns 415 Unsupported Media Type if a mutation
// request (POST/PUT/PATCH) has a body but the Content-Type is not application/json.
func requireJSONContentType(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if lacksJSONContentType(r) {
			respondError(w, r, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// requireSDKJSON is requireJSONAccept and requireJSONContentType on the SDK plane, but for the values of a run:
// an upload sends the value's own bytes and a read answers them, both as application/octet-stream.
func requireSDKJSON(next http.Handler) http.Handler {
	gated := requireJSONAccept(requireJSONContentType(next))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isSDKValueRoute(r.Method, r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		gated.ServeHTTP(w, r)
	})
}

// isSDKValueRoute reports whether method and path are POST /v2/sdk/runs/{run_id}/values or
// GET /v2/sdk/runs/{run_id}/values/{value_id}.
func isSDKValueRoute(method, path string) bool {
	rest, ok := strings.CutPrefix(path, sdkPrefix+"/runs/")
	if !ok {
		return false
	}
	runID, tail, ok := strings.Cut(rest, "/")
	if !ok || runID == "" {
		return false
	}
	switch method {
	case http.MethodPost:
		return tail == "values"
	case http.MethodGet:
		valueID, ok := strings.CutPrefix(tail, "values/")
		return ok && valueID != "" && !strings.Contains(valueID, "/")
	default:
		return false
	}
}

// lacksJSONContentType reports whether a mutation names another content type, or
// sends a body and names none.
func lacksJSONContentType(r *http.Request) bool {
	if r.Method != http.MethodPost && r.Method != http.MethodPut && r.Method != http.MethodPatch {
		return false
	}
	ct := r.Header.Get("Content-Type")
	if ct == "" {
		// A chunked request has ContentLength -1, so a missing Content-Type must
		// not pass as a bodyless request.
		return r.ContentLength != 0
	}
	mediaType, _, err := mime.ParseMediaType(ct)
	return err != nil || mediaType != mediaTypeJSON
}

// realIP extracts the client IP for rate-limit / lockout accounting.
//
// When trustedProxies is non-empty, it walks X-Forwarded-For from right to
// left, skipping entries whose IP is in the trusted-proxy set, and returns
// the first untrusted IP it finds (the real client). When trustedProxies is
// empty, X-Forwarded-For is ignored entirely and the connection's RemoteAddr
// is returned, because any client can append arbitrary XFF entries and a
// rightmost-entry policy would let attackers spoof the IP recorded for
// lockout (rotating it to evade auth-failure throttling).
func realIP(r *http.Request, trustedProxies []net.IPNet) string {
	remote := remoteAddrIP(r)
	if len(trustedProxies) == 0 {
		return remote
	}
	xff := strings.Join(r.Header.Values("X-Forwarded-For"), ", ")
	if xff == "" {
		return remote
	}
	if !ipInNets(remote, trustedProxies) {
		// The connecting peer is not a trusted proxy; ignore its XFF.
		return remote
	}
	for xff != "" {
		idx := strings.LastIndexByte(xff, ',')
		raw := xff
		if idx >= 0 {
			raw = xff[idx+1:]
			xff = xff[:idx]
		} else {
			xff = ""
		}
		candidate := strings.TrimSpace(raw)
		if candidate == "" {
			continue
		}
		if net.ParseIP(candidate) == nil {
			// A malformed hop cannot name a client. Fall back to the peer
			// instead of trusting an earlier, attacker-supplied line.
			return remote
		}
		if ipInNets(candidate, trustedProxies) {
			continue
		}
		return candidate
	}
	return remote
}

// limitRequests is httprate.LimitBy whose refusal has the error body of every other answer. The limiter sets
// Retry-After before it asks for the body.
func limitRequests(requests int, window time.Duration, key httprate.KeyFunc) func(http.Handler) http.Handler {
	return httprate.LimitBy(requests, window, key, httprate.WithLimitHandler(func(w http.ResponseWriter, r *http.Request) {
		respondError(w, r, http.StatusTooManyRequests, "rate limit exceeded")
	}))
}

// rateLimitKeyByIP is an httprate.KeyFunc that derives the rate-limit bucket
// from the trusted-proxy-aware client IP, instead of httprate's default which
// can be spoofed by clients in deployments where the server sees X-Forwarded-For.
func (s *Server) rateLimitKeyByIP(r *http.Request) (string, error) {
	return clientIPFromRequest(r, s.trustedProxies), nil
}

// rateLimitKeyByCaller is rateLimitKeyByIP, but an API key that has signed in has a bucket of its own, and so has a
// person with a valid session token of the dashboard: many of either share one address, such as that of a CI service
// or of the dashboard. A credential that does not verify is counted by its address, so nobody gets a new bucket by
// writing a new name in a token.
func (s *Server) rateLimitKeyByCaller(r *http.Request) (string, error) {
	if id := apiKeyIDFromContext(r.Context()); id != "" {
		return "key:" + id, nil
	}
	if sessionIDFromContext(r.Context()) != "" {
		return personBucket + actorFromContext(r.Context()), nil
	}
	token, isBearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if token = strings.TrimSpace(token); isBearer && s.sessions != nil && s.sessions.Claims(token) {
		if session, err := s.sessions.Verify(r.Context(), token); err == nil {
			return personBucket + session.UserID, nil
		}
	}
	return s.rateLimitKeyByIP(r)
}

// presentsCredential says the request carries a credential whose sign-in protects itself, so the limit of its address
// does not count it: a valid key has only the limits that an operator or its project sets (REST-107). A key or a
// token of a machine that does not verify counts towards the lockout of the address, after ten of them. A token of a
// run has no lockout, so its signature is checked here. A session is counted, in the bucket of the person.
func presentsCredential(s *Server, r *http.Request) bool {
	token, isBearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if token = strings.TrimSpace(token); !isBearer || token == "" || s.sessions != nil && s.sessions.Claims(token) {
		return false
	}
	if !strings.HasPrefix(r.URL.Path, sdkPrefix+"/") {
		return true
	}
	_, err := crypto.ParseRunToken(s.config.JWTSigningKey, token, s.authNow)
	return err == nil
}

// personBucket starts the rate limit key of a signed-in person.
const personBucket = "person:"

// remoteAddrIP returns the IP portion of r.RemoteAddr, stripping the port if
// present. It correctly handles IPv6 forms like "[::1]:1234".
func remoteAddrIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil {
		return host
	}
	return r.RemoteAddr
}

func clientIPFromRequest(r *http.Request, trustedProxies []net.IPNet) string {
	if ip := remoteIPFromContext(r.Context()); ip != "" {
		return ip
	}
	return realIP(r, trustedProxies)
}

// ipInNets reports whether the IP literal ip belongs to any of the given
// CIDR ranges. Invalid IPs return false.
func ipInNets(ip string, nets []net.IPNet) bool {
	parsed := net.ParseIP(ip)
	if parsed == nil {
		return false
	}
	for i := range nets {
		if nets[i].Contains(parsed) {
			return true
		}
	}
	return false
}

const ipv6AddressBits = 8 * net.IPv6len

// parseTrustedProxies converts a list of CIDR strings or bare IPs from
// configuration into net.IPNet ranges. Invalid entries are dropped; a
// warning is the caller's responsibility.
func parseTrustedProxies(entries []string) []net.IPNet {
	out := make([]net.IPNet, 0, len(entries))
	for _, raw := range entries {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if _, cidr, err := net.ParseCIDR(raw); err == nil {
			out = append(out, *cidr)
			continue
		}
		if ip := net.ParseIP(raw); ip != nil {
			mask := net.CIDRMask(32, 32)
			if ip.To4() == nil {
				mask = net.CIDRMask(ipv6AddressBits, ipv6AddressBits)
			}
			out = append(out, net.IPNet{IP: ip, Mask: mask})
		}
	}
	return out
}

// sseTokenAuth extracts auth token from ?token= query param for SSE endpoints
// where browsers cannot set custom headers (EventSource API limitation).
// Query tokens must be short-lived SSE JWTs. Long-lived API keys must be sent
// in the Authorization header so they do not leak through URLs or access logs.
func (s *Server) sseTokenAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("X-Internal-Secret") != "" {
			next.ServeHTTP(w, r)
			return
		}
		token := r.URL.Query().Get("token")
		if token == "" {
			next.ServeHTTP(w, r)
			return
		}

		// Try short-lived SSE JWT first (preferred path).
		if claims := s.parseSSEToken(token); claims != nil {
			recordAuthDecision(r.Context(), fieldJWT, fieldSuccess)
			if claims.IssuedAt != nil {
				recordAuthTokenAge(r.Context(), fieldJWT, claims.IssuedAt.Time)
			}
			ctx := withActor(r.Context(), access.Actor{
				Kind:          access.KindSSEToken,
				ID:            "sse:" + claims.ProjectID,
				ProjectID:     claims.ProjectID,
				EnvironmentID: claims.EnvironmentID,
				Scopes:        claims.Scopes,
			})
			s.serveAuthenticatedContext(next, w, r, withStreamOpener(ctx, claims))
			return
		}

		next.ServeHTTP(w, r)
	})
}

// withStreamOpener keeps the key or the person who asked for the token, so that the open stream can check them again.
func withStreamOpener(ctx context.Context, claims *SSETokenClaims) context.Context {
	if claims.APIKeyID != "" {
		ctx = context.WithValue(ctx, ctxStreamTokenKeyIDKey, claims.APIKeyID)
	}
	if claims.UserID != "" {
		ctx = context.WithValue(ctx, ctxStreamTokenPersonKey, streamPerson{userID: claims.UserID, sessionID: claims.SessionID})
	}
	return ctx
}

// bindEnvironment limits the request to one environment: handlers read it to
// reject another environment's resources, and the store pins the rows the
// request creates to it. An empty id keeps the request project-wide. An actor
// node already on the context answers the environment key itself, so only the
// store's caller-environment key needs another node.
func bindEnvironment(ctx context.Context, environmentID string) context.Context {
	if environmentID == "" {
		return ctx
	}
	switch node := ctx.(type) {
	case *actorRequestContext:
		node.grant.environmentID = environmentID
	case *apiKeyActorRequestContext:
		node.grant.environmentID = environmentID
	default:
		ctx = context.WithValue(ctx, ctxEnvironmentIDKey, environmentID)
	}
	return store.ContextWithCallerEnvironment(ctx, environmentID)
}

// databaseScopeFor is databaseScope against a context that may carry values
// the request does not yet have on it, so authentication middleware needs one
// request copy instead of two. It mirrors databaseScope exactly.
//
//nolint:revive // r is the request whose context is inherited
func databaseScopeFor(r *http.Request, ctx context.Context) context.Context {
	if projectID := projectIDFromContext(ctx); projectID != "" {
		return store.ProjectScopedContext(ctx, projectID)
	}
	if isInternalCaller(ctx) {
		return store.PlatformContext(ctx, store.PlatformOperator)
	}
	if strings.HasPrefix(r.URL.Path, organizationPrefix+"/") || isOrganizationRoute(r) {
		return store.PlatformContext(ctx, store.PlatformOrganization)
	}
	return ctx
}

func projectIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(ctxProjectIDKey).(string); ok {
		return v
	}
	return ""
}

func remoteIPFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(ctxRemoteIPKey).(string); ok {
		return v
	}
	return ""
}

func userAgentFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(ctxUserAgentKey).(string); ok {
		return v
	}
	return ""
}

func requestIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(ctxRequestIDKey).(string); ok {
		return v
	}
	return ""
}

func traceIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(ctxTraceIDKey).(string); ok {
		return v
	}
	return ""
}

const requestIDMaxLength = 128

// sanitizeRequestID drops a client-supplied request id that is too long or
// carries characters outside the bounded correlation-id alphabet, so chi
// generates a fresh server id instead.
func sanitizeRequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if raw := r.Header.Get(chimw.RequestIDHeader); raw != "" && !validRequestID(raw) {
			r.Header.Del(chimw.RequestIDHeader)
		}
		next.ServeHTTP(w, r)
	})
}

func validRequestID(id string) bool {
	if id == "" || len(id) > requestIDMaxLength {
		return false
	}
	for i := range len(id) {
		c := id[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '.', c == '_', c == ':', c == '/', c == '-':
		default:
			return false
		}
	}
	return true
}

// attachAuditContext middleware stamps the request context with the
// forensic metadata (remote IP, user agent, request ID, trace ID) that
// audit events will later record. Installed early in the middleware
// chain so every downstream handler, even those that bypass auth,
// sees the same set of values.
//
//nolint:contextcheck // auditRequestContext wraps r.Context and inherits cancellation
func (s *Server) attachAuditContext(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		remoteIP := realIP(r, s.trustedProxies)
		ua := r.UserAgent()
		if len(ua) > auditUserAgentMaxBytes {
			ua = ua[:auditUserAgentMaxBytes]
		}
		reqID := chimw.GetReqID(ctx)
		// The span is empty when tracing is disabled; in that case
		// SpanContext is invalid, the attribute is not stamped and the
		// trace id stays blank.
		span := oteltrace.SpanFromContext(ctx)
		sc := span.SpanContext()
		var traceID string
		if sc.IsValid() {
			if reqID != "" {
				// Stamp the request ID onto the active OTel span so trace
				// explorers (Grafana, Tempo, Honeycomb) can pivot to the log
				// line that carries the same value.
				span.SetAttributes(attribute.String(attrRequestID, reqID))
			}
			// Trace ID: populated by OTel middleware if installed. We read
			// it via the span context to avoid a hard dependency on
			// otelchi's internal context keys.
			if tid := sc.TraceID(); tid.IsValid() {
				traceID = tid.String()
			}
		}
		ctx = &auditRequestContext{
			Context:   ctx,
			remoteIP:  remoteIP,
			userAgent: ua,
			requestID: reqID,
			traceID:   traceID,
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// errProjectMismatch is returned when a resource's project_id does not match the
// authenticated project. Handlers should map this to 404 (not 403) to avoid
// leaking the existence of cross-project resources.
var errProjectMismatch = errors.New("resource does not belong to the authenticated project")

// requireProjectMatch verifies that resourceProjectID matches the project in
// the request context. It returns errProjectMismatch when they differ. Internal
// callers that operate without a project context (scheduler, worker) should not
// use this helper.
func requireProjectMatch(ctx context.Context, resourceProjectID string) error {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil // internal caller without project context
	}
	if resourceProjectID != projectID {
		return errProjectMismatch
	}
	return nil
}

// errEnvironmentMismatch is returned when an API key is bound to an
// environment that differs from the resource's environment. Handlers
// should map this to 404 (not 403) to avoid leaking the existence of
// resources in other environments.
var errEnvironmentMismatch = errors.New("resource does not belong to the authenticated environment")

// environmentIDFromContext returns the EnvironmentID stamped onto the
// request by apiKeyAuth. Empty string means the caller is not bound to a
// specific environment and may access resources in any environment of
// their project.
func environmentIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(ctxEnvironmentIDKey).(string); ok {
		return v
	}
	return ""
}

// requireEnvironmentMatch enforces that an environment-scoped API key
// can only access resources in its own environment. The conservative
// rule: if the caller is bound to env X, every resource it touches must
// also be bound to env X. Resources without an EnvironmentID (legacy or
// unset) are also rejected for env-scoped keys to prevent silent
// privilege escalation when keys are progressively rolled out.
// Project-wide keys (empty ctx env) skip the check.
func requireEnvironmentMatch(ctx context.Context, resourceEnvironmentID string) error {
	callerEnv := environmentIDFromContext(ctx)
	if callerEnv == "" {
		return nil
	}
	if resourceEnvironmentID != callerEnv {
		return errEnvironmentMismatch
	}
	return nil
}

func requireProjectWideScope(ctx context.Context, resource string) error {
	if environmentIDFromContext(ctx) == "" {
		return nil
	}
	return huma.Error403Forbidden(resource + " requires a project-wide key")
}

func (s *Server) requireRunAccess(ctx context.Context, runID string) error {
	_, accessErr := s.ownedRun(ctx, runID)
	return accessErr
}

func orgIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(ctxOrgIDKey).(string); ok {
		return v
	}
	return ""
}

//nolint:gocognit,maintidx // Authentication stays whole.
func (s *Server) apiKeyAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clientIP := clientIPFromRequest(r, s.trustedProxies)
		// The lockout, the key and the quota of the project the key is expected to
		// belong to are read in one round trip. The quota is kept only if the key
		// turns out to belong to that project.
		pre := s.prefetchAuth(r, clientIP)
		if pre != nil {
			defer releaseAuthPrefetch(pre)
		}
		authenticator := access.KeyAuthenticator{
			Lockout: s.authLimiter,
			Now:     s.authClock,
		}
		if pre != nil {
			authenticator.Lookup = pre.lookupFn
			authenticator.Checked = &pre.check
		} else {
			authenticator.Lookup = s.lookupAPIKeyForAuth
		}
		actor, apiKey, err := authenticator.Authenticate(r.Context(), clientIP, r.Header.Get("Authorization"))
		if err != nil {
			if pre != nil {
				pre.refused(r.Context(), s, err)
			}
			if errors.Is(err, access.ErrLockedOut) {
				recordAuthDecision(r.Context(), fieldAPIKey, "throttled")
				recordAuthRateLimitThrottled(r.Context(), fieldAPIKey)
			} else {
				recordAuthDecision(r.Context(), fieldAPIKey, fieldFailure)
			}
			respondAccessError(w, r, err)
			return
		}
		recordAuthDecision(r.Context(), fieldAPIKey, fieldSuccess)
		recordAuthTokenAge(r.Context(), fieldAPIKey, apiKey.CreatedAt)

		// A key in use is touched once a minute, so most requests start no task for it.
		if store.APIKeyTouchDue(apiKey.ID) {
			touchCtx := store.PlatformContext(context.WithoutCancel(r.Context()), store.PlatformCredential)
			s.runInBackground("api key last use", func() {
				ctx, cancel := context.WithTimeout(touchCtx, 2*time.Second)
				defer cancel()
				if err := s.apiKeyStore().TouchAPIKeyLastUsed(ctx, apiKey.ID); err != nil {
					slog.ErrorContext(ctx, "failed to touch api key last used", "key_id", apiKey.ID, fieldError, err)
				}
			})
		}

		// Actor identity: API key requests are always attributed to the key itself.
		// User-level actor context is only set via internal secret auth (see below)
		// to prevent API key holders from impersonating users via X-Actor-Id headers.
		//
		// An org-scoped key carries its org so cross-project queries work. An
		// environment-scoped key carries its bound environment so resource handlers
		// can reject requests targeting a different environment (see
		// requireEnvironmentMatch); a key with none has project-wide reach.
		node := newAPIKeyActorNode(r.Context(), actor, apiKey)
		ctx := context.Context(node)
		if pre != nil {
			ctx = pre.settle(ctx, s, apiKey)
		}
		ctx = bindEnvironment(ctx, actor.EnvironmentID)

		// Tenant ids go on the span, never on metric labels (see telemetry.SetSpanTenant).
		telemetry.SetSpanTenant(ctx, apiKey.ProjectID, apiKey.EnvironmentID) //nolint:contextcheck // ctx wraps r.Context and inherits cancellation

		s.serveAuthenticatedContext(next, w, r, ctx) //nolint:contextcheck // ctx wraps r.Context and inherits cancellation
	})
}

// authNow is the clock the API key lifetime checks read; tests set authClock to
// pin the instant a key expires or its grace window ends.
func (s *Server) authNow() time.Time {
	if s.authClock != nil {
		return s.authClock()
	}
	return time.Now()
}

func (s *Server) lookupAPIKeyForAuth(ctx context.Context, keyHash string) (*domain.APIKey, error) {
	// The key names the project, so it is found before there is one.
	if s.apiKeyCache == nil {
		return s.apiKeyStore().GetAPIKeyByHash(store.PlatformContext(ctx, store.PlatformCredential), keyHash)
	}
	return s.apiKeyCache.Get(ctx, keyHash, func(loadCtx context.Context, hash string) (*domain.APIKey, error) {
		return s.apiKeyStore().GetAPIKeyByHash(store.PlatformContext(loadCtx, store.PlatformCredential), hash)
	})
}

func (s *Server) apiKeyOrSecretAuth(next http.Handler) http.Handler {
	apiKeyHandler := s.apiKeyAuth(next)
	sessionHandler := s.sessionAuth(next)
	oidcHandler := s.oidcAuth(next)
	internalHandler := s.internalSecretAuth(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// SSE token auth may have already authenticated via a short-lived JWT.
		if actorType, _ := r.Context().Value(ctxActorTypeKey).(string); actorType == "sse_token" {
			next.ServeHTTP(w, r)
			return
		}

		authHeader := r.Header.Get("Authorization")
		if strings.HasPrefix(authHeader, "Bearer strait_") {
			apiKeyHandler.ServeHTTP(w, r)
			return
		}
		hasBearerToken := strings.HasPrefix(authHeader, "Bearer ")
		// A token naming the session audience goes to the session verifier and
		// nowhere else, so a refused session never gets a second reading.
		if hasBearerToken && s.sessions != nil && s.sessions.Claims(strings.TrimSpace(strings.TrimPrefix(authHeader, "Bearer "))) {
			sessionHandler.ServeHTTP(w, r)
			return
		}
		oidcEnabled := s.oidcVerifier != nil && s.oidcVerifier.enabled
		if hasBearerToken && oidcEnabled {
			oidcHandler.ServeHTTP(w, r)
			return
		}

		internalHandler.ServeHTTP(w, r)
	})
}

//nolint:gocognit,maintidx // Authentication stays whole.
func (s *Server) oidcAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clientIP := clientIPFromRequest(r, s.trustedProxies)

		check := s.authLimiter.CheckScoped(r.Context(), clientIP, ratelimit.AuthScopeOIDC)
		if check.Blocked {
			recordAuthDecision(r.Context(), "oidc", "throttled")
			recordAuthRateLimitThrottled(r.Context(), "oidc")
			w.Header().Set(headerRetryAfter, strconv.Itoa(int(check.RetryAfter.Seconds())))
			respondError(w, r, http.StatusTooManyRequests, ratelimit.BlockedError(check.RetryAfter))
			return
		}

		authHeader := r.Header.Get("Authorization")
		token := strings.TrimSpace(strings.TrimPrefix(authHeader, "Bearer "))
		if token == "" {
			s.authLimiter.RecordFailureScoped(r.Context(), clientIP, ratelimit.AuthScopeOIDC)
			recordAuthDecision(r.Context(), "oidc", fieldFailure)
			respondError(w, r, http.StatusUnauthorized, "missing bearer token")
			return
		}

		claims, err := s.oidcVerifier.verifyContext(r.Context(), token)
		if errors.Is(err, access.ErrUnavailable) {
			// The issuer's keys could not be fetched: not the caller's failure.
			slog.WarnContext(r.Context(), "oidc signing keys unavailable", fieldError, err)
			recordAuthDecision(r.Context(), "oidc", fieldFailure)
			respondAccessError(w, r, err)
			return
		}
		if err != nil {
			s.authLimiter.RecordFailureScoped(r.Context(), clientIP, ratelimit.AuthScopeOIDC)
			recordAuthDecision(r.Context(), "oidc", fieldFailure)
			respondError(w, r, http.StatusUnauthorized, "invalid bearer token")
			return
		}

		s.authLimiter.SucceedScoped(r.Context(), clientIP, ratelimit.AuthScopeOIDC, check)
		recordAuthDecision(r.Context(), "oidc", fieldSuccess)
		if claims.IssuedAt != nil {
			recordAuthTokenAge(r.Context(), "oidc", claims.IssuedAt.Time)
		}

		// Scopes the token names restrict what the person can do beyond their
		// database role: least privilege from the OAuth consent screen.
		ctx := withActor(r.Context(), access.Actor{Kind: access.KindUser, ID: claims.Subject, Ceiling: claims.Scopes()})
		if projectID := namedProject(r); projectID != "" {
			if s.store == nil {
				respondError(w, r, http.StatusServiceUnavailable, "service unavailable")
				return
			}
			// Authentication runs before serveAuthenticated applies the final
			// request scope. The role and machine-mapping lookups need the
			// project scope now so forced RLS can see their rows.
			projectCtx := store.ProjectScopedContext(ctx, projectID)
			projectCtx = context.WithValue(projectCtx, ctxProjectIDKey, projectID)
			hasAccess, accessErr := s.roleStore().UserHasProjectAccess(projectCtx, claims.Subject, projectID)
			if accessErr != nil {
				slog.WarnContext(r.Context(), "failed to check project access", "user", claims.Subject, "project", projectID, fieldError, accessErr)
				respondError(w, r, http.StatusForbidden, "unable to verify project access")
				return
			}
			if !hasAccess {
				// No project role: this is a machine, if the project maps it.
				s.serveMachine(next, w, r.WithContext(projectCtx), token, claims, projectID)
				return
			}
			ctx = projectCtx
		}

		s.syncKnownActor(ctx, claims.Subject, claims.Email, claims.Name)

		s.serveAuthenticatedContext(next, w, r, ctx)
	})
}

// serveMachine serves a verified token that holds no role in the project with
// what the project's claim mappings give it. Machines are not recorded as known
// actors: they are not people.
func (s *Server) serveMachine(next http.Handler, w http.ResponseWriter, r *http.Request, token string, claims *oidcClaims, projectID string) {
	raw, err := oidcRawClaims(token)
	if err != nil {
		respondError(w, r, http.StatusUnauthorized, "invalid bearer token")
		return
	}
	actor, err := access.AuthenticateMachine(r.Context(), s.store, access.MachineToken{
		Subject: claims.Subject, Claims: raw, Scopes: claims.Scopes(),
	}, projectID)
	if err != nil {
		if errors.Is(err, access.ErrUnavailable) {
			slog.WarnContext(r.Context(), "failed to read claim mappings", "project", projectID, fieldError, err)
		}
		respondAccessError(w, r, err)
		return
	}
	s.serveAuthenticated(next, w, r.WithContext(withActor(r.Context(), actor)))
}

func (s *Server) internalSecretAuth(next http.Handler) http.Handler {
	return s.requireInternalSecret(s.asInternalCaller(next))
}

// instanceSecretAuth is internalSecretAuth for the instance routes: a caller without the secret gets the answer of
// a path that does not exist, so it cannot learn that the routes are there. A locked out address gets it too, also
// with the right secret, or a guess could be told from a miss.
func (s *Server) instanceSecretAuth(next http.Handler) http.Handler {
	return s.checkInternalSecret(s.asInternalCaller(next), func(w http.ResponseWriter, r *http.Request, _ int, _ any) {
		w.Header().Del(headerRetryAfter)
		notFoundHandler(w, r)
	})
}

// asInternalCaller marks a request that carried the internal secret.
func (s *Server) asInternalCaller(next http.Handler) http.Handler {
	recorded := s.recordManagementRequests(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The compact node marks the request as authenticated via internal
		// secret and carries its optional project and actor values. This flag is
		// checked by isInternalCaller() and requireAdmin(), and is set here,
		// behind requireInternalSecret, so unauthenticated requests (no secret,
		// wrong secret) never have it.
		node := &internalRequestContext{Context: r.Context()}

		// Optionally carry explicit project context for internal calls (e.g. RBAC management).
		// Check X-Project-Id header first, fall back to query param for backward compat.
		if projectID := projectIDOf(r.Header.Get("X-Project-Id")); projectID != "" {
			node.projectID, node.hasProject = projectID, true
		} else if projectID := projectIDOf(r.URL.Query().Get(fieldProjectID)); projectID != "" {
			node.projectID, node.hasProject = projectID, true
		}

		// Internal secret is trusted: extract actor identity from headers.
		// Only internal services (the app) can set X-Actor-Id to act on behalf of users.
		if actorID := r.Header.Get("X-Actor-Id"); actorID != "" {
			node.actorID, node.actorType, node.hasActor = actorID, actorTypeUser, true

			s.syncKnownActor(node, actorID, r.Header.Get("X-Actor-Email"), r.Header.Get("X-Actor-Name")) //nolint:contextcheck // node wraps r.Context
		}

		s.serveAuthenticatedContext(recorded, w, r, node) //nolint:contextcheck // recorded wraps r.Context
	})
}

// requireInternalSecret refuses a request without the internal secret, and an
// address that tried too many wrong ones.
func (s *Server) requireInternalSecret(next http.Handler) http.Handler {
	return s.checkInternalSecret(next, respondError)
}

// checkInternalSecret is requireInternalSecret with the answer to a refused request left to the caller.
func (s *Server) checkInternalSecret(
	next http.Handler, refuse func(w http.ResponseWriter, r *http.Request, status int, err any),
) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clientIP := clientIPFromRequest(r, s.trustedProxies)

		// Check if this IP is locked out from too many failed attempts.
		check := s.authLimiter.CheckScoped(r.Context(), clientIP, ratelimit.AuthScopeInternalSecret)
		if check.Blocked {
			recordAuthDecision(r.Context(), fieldInternalSecret, "throttled")
			recordAuthRateLimitThrottled(r.Context(), fieldInternalSecret)
			w.Header().Set(headerRetryAfter, strconv.Itoa(int(check.RetryAfter.Seconds())))
			refuse(w, r, http.StatusTooManyRequests, ratelimit.BlockedError(check.RetryAfter))
			return
		}

		secret := internalSecretFromRequest(r)
		if secret == "" || !crypto.ConstantTimeEqualString(secret, s.config.InternalSecret) {
			s.authLimiter.RecordFailureScoped(r.Context(), clientIP, ratelimit.AuthScopeInternalSecret)
			recordAuthDecision(r.Context(), fieldInternalSecret, fieldFailure)
			refuse(w, r, http.StatusUnauthorized, "invalid or missing internal secret")
			return
		}

		s.authLimiter.SucceedScoped(r.Context(), clientIP, ratelimit.AuthScopeInternalSecret, check)
		recordAuthDecision(r.Context(), fieldInternalSecret, fieldSuccess)
		next.ServeHTTP(w, r)
	})
}

func internalSecretFromRequest(r *http.Request) string {
	if r == nil {
		return ""
	}
	if secret := r.Header.Get("X-Internal-Secret"); secret != "" {
		return secret
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	const bearerPrefix = "Bearer "
	if len(auth) > len(bearerPrefix) && strings.EqualFold(auth[:len(bearerPrefix)], bearerPrefix) {
		return strings.TrimSpace(auth[len(bearerPrefix):])
	}
	return ""
}

// requestLogger logs structured request/response information including
// method, path, query parameters, status, timing, and client metadata.
//
//nolint:maintidx // request logging keeps the status, health and query rules together.
func (s *Server) requestLogger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ww, ok := w.(chimw.WrapResponseWriter)
		if !ok {
			ww = chimw.NewWrapResponseWriter(w, r.ProtoMajor)
		}
		next.ServeHTTP(ww, r)

		status := ww.Status()
		requestID := chimw.GetReqID(r.Context())
		if status < http.StatusBadRequest && isOperationalHealthPath(r.URL.Path) {
			return
		}
		if !s.shouldLogRequest(status) {
			return
		}

		route := chiRoutePattern(r)
		if route == "" {
			route = unmatchedRoute
		}
		attrs := []slog.Attr{
			slog.String(fieldMethod, boundedLogString(r.Method, requestLogMaxMethodBytes)),
			slog.String(fieldPath, boundedLogString(r.URL.Path, requestLogMaxPathBytes)),
			slog.String("route", route),
			slog.Int(fieldStatus, ww.Status()),
			slog.Int64("duration_ms", time.Since(start).Milliseconds()),
			slog.Int("bytes", ww.BytesWritten()),
			slog.String("remote_addr", r.RemoteAddr),
			slog.String("client_ip", clientIPFromRequest(r, s.trustedProxies)),
			slog.String("user_agent", boundedLogString(r.UserAgent(), requestLogMaxUserAgentBytes)),
			slog.String(fieldRequestID, requestID),
		}

		// Include sanitized query parameters (omit auth-related keys).
		if rawQuery := r.URL.RawQuery; rawQuery != "" {
			attrs = append(attrs, slog.Any("query", boundedLogString(sanitizeQuery(r.URL.Query()), requestLogMaxQueryBytes)))
		}

		// Include Content-Length when present (useful for POST/PUT sizing).
		if r.ContentLength > 0 {
			attrs = append(attrs, slog.Int64("content_length", r.ContentLength))
		}

		// Log at appropriate level based on status code.
		switch {
		case status >= http.StatusInternalServerError:
			slog.LogAttrs(r.Context(), slog.LevelError, "request", attrs...)
		case status >= http.StatusBadRequest:
			slog.LogAttrs(r.Context(), slog.LevelWarn, "request", attrs...)
		default:
			slog.LogAttrs(r.Context(), slog.LevelInfo, "request", attrs...)
		}
	})
}

// shouldLogRequest samples successful requests by a server-side counter, so a
// caller-chosen X-Request-Id cannot force its own requests into the log.
func (s *Server) shouldLogRequest(status int) bool {
	if status >= http.StatusBadRequest {
		return true
	}
	if successRequestLogSampleModulo <= 1 {
		return true
	}
	return s.successLogCounter.Add(1)%uint64(successRequestLogSampleModulo) == 0
}

// boundedLogString keeps attacker-controlled request metadata from amplifying
// log volume through a single request.
func boundedLogString(value string, maxBytes int) string {
	if len(value) <= maxBytes {
		return value
	}
	return value[:maxBytes] + "..."
}

func (s *Server) requestMetrics(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.metrics == nil {
			next.ServeHTTP(w, r)
			return
		}
		s.metrics.HTTPInflightRequests.Add(r.Context(), 1)
		start := time.Now()
		var status int
		if ww, ok := w.(chimw.WrapResponseWriter); ok {
			next.ServeHTTP(w, r)
			status = ww.Status()
		} else {
			ww := chimw.NewWrapResponseWriter(w, r.ProtoMajor)
			next.ServeHTTP(ww, r)
			status = ww.Status()
		}
		duration := time.Since(start).Seconds()
		s.metrics.HTTPRequestDuration.Record(context.Background(), duration, requestMetricOption(r, status)) //nolint:contextcheck // the request is over; its metrics are recorded either way.
		s.metrics.HTTPInflightRequests.Add(context.Background(), -1)                                         //nolint:contextcheck // the request is over; its metrics are recorded either way.
	})
}

func apiKeyIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(ctxAPIKeyIDKey).(string); ok {
		return v
	}
	return ""
}

func actorFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(ctxActorIDKey).(string); ok {
		return v
	}
	return ""
}

func scopesFromContext(ctx context.Context) []string {
	if v, ok := ctx.Value(ctxScopesKey).([]string); ok {
		return v
	}
	return nil
}

// isInternalCaller returns true only when the request was authenticated via
// the X-Internal-Secret header. Checking this flag is more reliable than
// checking scopesFromContext(ctx) == nil because nil scopes are also present
// on unauthenticated requests that bypassed auth middleware entirely.
func isInternalCaller(ctx context.Context) bool {
	v, _ := ctx.Value(ctxInternalCallerKey).(bool)
	return v
}

// requireInternalSecretMiddleware is a chi middleware that enforces
// internal-secret-only access at the router layer. It returns 403 for any
// request that was not positively authenticated via the X-Internal-Secret
// header (i.e. isInternalCaller returns false). Applying this at the route
// group level provides defense-in-depth: even if a handler's own requireAdmin
// call were skipped or removed, the middleware layer still gates access.
func (s *Server) requireInternalSecretMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !isInternalCaller(r.Context()) {
			respondError(w, r, http.StatusForbidden, "admin access required")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// requirePermission returns a middleware that checks authorization based on
// the actor type. For API keys, it checks scopes. For users, it loads their
// role permissions from the database.
func (s *Server) requirePermission(permission string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			decision := s.authorizePermissionRequest(r, permission)
			if decision.allowed {
				next.ServeHTTP(w, r)
				return
			}
			respondError(w, r, decision.status, decision.message)
		})
	}
}

type permissionDecision struct {
	allowed bool
	status  int
	message string
}

func (s *Server) authorizePermissionRequest(r *http.Request, permission string) permissionDecision {
	resType, resID := resourceFromRequest(r)
	err := s.authorizeContext(r.Context(), requestPermissions{s: s}, permission, access.Resource{Type: resType, ID: resID})
	if err != nil {
		return permissionDecision{status: accessStatus(err), message: access.Reason(err, "access denied")}
	}
	return permissionDecision{allowed: true}
}

func (s *Server) requireAnyPermission(permissions ...string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			for _, permission := range permissions {
				if s.hasProjectPermission(r.Context(), permission) {
					next.ServeHTTP(w, r)
					return
				}
			}
			respondError(w, r, http.StatusForbidden, "insufficient permissions")
		})
	}
}

func (s *Server) hasProjectPermission(ctx context.Context, permission string) bool {
	return s.authorizeContext(ctx, requestPermissions{s: s}, permission, access.Resource{}) == nil
}

type versionedUserPermissionStore interface {
	GetUserPermissionsWithVersionScoped(ctx context.Context, scope store.ProjectScope, userID string) ([]string, int64, error)
}

func (s *Server) loadUserPermissionsForCache(ctx context.Context, projectID, actorID string) (permissions []string, version int64, err error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return nil, 0, err
	}
	if versioned, ok := s.store.(versionedUserPermissionStore); ok {
		return versioned.GetUserPermissionsWithVersionScoped(ctx, scope, actorID)
	}
	perms, err := s.roleStore().GetUserPermissionsScoped(ctx, scope, actorID)
	if err != nil {
		return nil, 0, err
	}
	return perms, time.Now().UnixNano(), nil
}

// resourceFromRequest extracts the resource type and ID from the chi route context.
// Returns empty strings if the request doesn't target a specific resource.
func resourceFromRequest(r *http.Request) (resourceType, resourceID string) {
	return resourceOfContext(r.Context())
}

func resourceOfContext(ctx context.Context) (resourceType, resourceID string) {
	rctx := chi.RouteContext(ctx)
	if rctx == nil {
		return "", ""
	}

	params := rctx.URLParams
	for i, key := range params.Keys {
		switch key {
		case pathParamJobID:
			resourceType = fieldJob
		case pathParamPipelineID:
			resourceType = fieldPipeline
		case pathParamRunID:
			resourceType = resourceRun
		default:
			continue
		}
		// The permission of a section is checked before requireUUIDPath.
		id, err := uuidOfPathID(key, params.Values[i])
		if err != nil {
			id = params.Values[i]
		}
		return resourceType, id
	}
	return "", ""
}

func (s *Server) resourceTags(ctx context.Context, resourceType, resourceID string) (map[string]string, bool) {
	switch resourceType {
	case fieldJob:
		job, err := s.tenantJob(ctx, resourceID)
		if err != nil {
			return nil, false
		}
		if job == nil {
			return nil, false
		}
		if len(job.Tags) == 0 {
			return nil, false
		}
		return job.Tags, true
	case fieldPipeline:
		wf, err := s.tenantPipeline(ctx, resourceID)
		if err != nil {
			return nil, false
		}
		if wf == nil {
			return nil, false
		}
		if len(wf.Tags) == 0 {
			return nil, false
		}
		return wf.Tags, true
	default:
		return nil, false
	}
}

// projectContextMiddleware serves the long-lived stream routes, which cannot
// hold a transaction open for the life of a stream. Their statements are held to
// the caller's project by the scope databaseScope put on the request context,
// one statement at a time. The setting made here is transaction-local and ends
// with its own statement; the main /v2 group uses rlsTxMiddleware instead.
func (s *Server) projectContextMiddleware(next http.Handler) http.Handler {
	setter, ok := s.store.(ProjectContextSetter)
	if !ok {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		projectID := projectIDFromContext(r.Context())
		if projectID != "" {
			if err := setter.SetProjectContext(r.Context(), projectID); err != nil {
				slog.Warn("failed to set project context for RLS", fieldProjectID, projectID, fieldError, err)
			}
			defer func() { //nolint:contextcheck // the closure clears on the request context it set.
				if err := setter.SetProjectContext(r.Context(), ""); err != nil {
					slog.Warn("failed to clear project context for RLS", fieldError, err)
				}
			}()
		}
		next.ServeHTTP(w, r)
	})
}

// rlsTxMiddleware wraps each request in a per-request Postgres transaction
// and binds it to the request context via store.ContextWithTx. Every store
// method called during the request routes its queries through that tx
// (via the ctxAwareDBTX wrapper installed by store.NewWithContextRouting),
// which means the SELECT set_config('app.current_project_id', $1, true)
// call made at the start of the tx actually persists for every subsequent
// query in the request. Without this, RLS tenant isolation does not work
// under a connection pool because set_config's transaction-local setting
// is lost the moment an implicit transaction commits.
//
// The middleware fails closed: any error beginning the tx, setting the
// project context, or (after the handler runs) committing the tx results
// in a 500 response. A panic in the handler rolls the tx back and
// re-panics so the server's outer recovery middleware still handles it.
//
// A refused request changes nothing: the tx rolls back on every response with
// a status of 400 or more, so a handler that wrote before it refused leaves no
// row behind. The one exception is a 5xx from a handler that called
// commitRequestTxOnServerError. An audit entry for a refused request does not
// ride on this tx; it goes through emitAuditEventAsync, which writes on a
// context of its own.
//
// Apply this middleware only to short-lived request handlers. Long-lived
// SSE or streaming routes continue to use projectContextMiddleware and
// rely on application-level filtering in the handler.
//
//nolint:contextcheck,gocognit,gocyclo,maintidx,cyclop // The tenant transaction stays whole; its completion hooks run after it, on a context the client cannot cancel.
func (s *Server) rlsTxMiddleware(next http.Handler) http.Handler {
	if s.txPool == nil {
		// No tx pool configured (unit tests with a mock store). Fall
		// back to the legacy middleware so tests still exercise the
		// SetProjectContext code path.
		return s.projectContextMiddleware(next)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if bypassRLSTxBuffer(r) {
			s.projectContextMiddleware(next).ServeHTTP(w, r)
			return
		}

		projectID := projectIDFromContext(r.Context())
		if projectID == "" {
			// Routes with no project context (public endpoints, health
			// checks) skip the tx wrap entirely.
			giveBack, err := dbSlotFrom(r.Context()).take(r.Context())
			if err != nil {
				refuseWithoutConnection(s, w, r, err)
				return
			}
			defer giveBack()
			next.ServeHTTP(w, r)
			return
		}
		if isReadMethod(r.Method) {
			s.serveProjectRead(w, r, next, projectID)
			return
		}

		// The body is read before the transaction can take a connection: a caller that sends it slowly
		// would hold the connection for as long, and a pool of them would stop every other request.
		slot := dbSlotFrom(r.Context())
		if r.ContentLength != 0 {
			slot.lend()
		}
		s.peekRequestBody(r)
		ctx, proceed := s.admitEnqueueBeforeTx(w, r, projectID)
		if !proceed {
			return
		}
		s.prepareLeaseBeforeTx(r, projectID)
		reservation := s.reserveBulkBeforeTx(r, projectID)
		ctx = reservation.Context(ctx)
		// It stays false for a commit that failed, whose outcome is unknown.
		storedNothing := false
		defer func() { s.releaseReservation(r.Context(), projectID, reservation, storedNothing) }()
		admissionCtx, admissionCancel := context.WithTimeout(ctx, databaseAdmissionOperationTimeout)
		tx, err := store.BeginRequestTxWith(admissionCtx, s.txPool, projectID, store.RequestTxOptions{
			AcquireTimeout: databaseAdmissionOperationTimeout,
			Admit:          slot.take,
			CommitTimeout:  requestCommitTimeout,
		})
		admissionCancel()
		if err != nil {
			storedNothing = true
			refuseWithoutConnection(s, w, r, err)
			return
		}

		hooks := &txCompletionHooks{}
		ctx, txEnd := store.ContextWithTxEnd(ctx, tx)
		hooks.add(txEnd.Committed, nil)
		ctx = context.WithValue(ctx, ctxTxCompletionHooksKey, hooks)
		// An enqueue on this transaction keeps the bucket lease it takes, credited
		// when the transaction commits.
		ctx = queue.WithTxEnd(ctx, func(afterCommit, afterRollback func()) bool {
			hooks.add(func(context.Context) { afterCommit() }, func(context.Context) { afterRollback() })
			return true
		})

		// Track whether a panic occurred so we can rollback instead of
		// committing. Without this, a recovered panic could leave the
		// handler's partial writes committed.
		panicked := true
		defer func() {
			if ended, unknown := store.RequestTxCommitted(tx); panicked && ended && unknown == nil {
				hooks.runCommit(context.Background())
				return
			}
			if panicked {
				storedNothing = true
				rollbackDetached(ctx, tx, "after panic")
				hooks.runRollback(context.Background())
			}
		}()

		bw := newBufferedResponseWriter(maxRLSBufferedResponseBytes)
		defer bw.release()
		next.ServeHTTP(bw, r.WithContext(ctx))

		panicked = false
		// refused answers a request that got no connection. The handler may have made anything of the
		// error, a success included, so what it answered is dropped. There is no transaction to roll back.
		refused := func() bool {
			refusal := store.RequestTxRefusal(tx)
			if refusal == nil {
				return false
			}
			storedNothing = true
			slog.InfoContext(ctx, "request got no database connection", fieldProjectID, projectID, fieldError, refusal)
			hooks.runRollback(context.Background())
			refuseWithoutConnection(s, w, r, refusal)
			return true
		}
		if refused() {
			return
		}
		if ended, unknown := store.RequestTxCommitted(tx); ended {
			// The handler's last statement was the whole transaction. What it answered stands, unless nobody
			// knows whether the statement was stored.
			if unknown != nil {
				hooks.runRollback(context.Background())
				slog.WarnContext(ctx, "request commit outcome unknown", fieldProjectID, projectID, fieldError, unknown)
				respondCommitOutcomeUnknown(w, r)
				return
			}
			hooks.runCommit(context.Background())
			bw.FlushTo(w)
			return
		}
		if err := bw.Err(); err != nil {
			storedNothing = true
			rollbackDetached(ctx, tx, "after oversized response")
			hooks.runRollback(context.Background())
			respondError(w, r, http.StatusRequestEntityTooLarge, err.Error())
			return
		}
		if rollsBackRequestTx(bw.status, hooks) {
			storedNothing = true
			rollbackDetached(ctx, tx, "after error response")
			hooks.runRollback(context.Background())
			bw.FlushTo(w)
			return
		}
		// The database may finish a commit that nobody waits for, so the commit does not end
		// with the request or with the short bound of the statements before it.
		commitCtx, commitCancel := context.WithTimeout(context.WithoutCancel(ctx), requestCommitTimeout)
		err = tx.Commit(commitCtx)
		commitCancel()
		// Every commit error is a failure, a canceled one included: the work did
		// not commit or its outcome is unknown, so the buffered success response
		// is dropped.
		if err != nil {
			if refused() {
				return
			}
			hooks.runRollback(context.Background())
			if commitOutcomeUnknown(err) {
				slog.WarnContext(ctx, "request commit outcome unknown", fieldProjectID, projectID, fieldError, err)
				respondCommitOutcomeUnknown(w, r)
				return
			}
			if s.databaseAdmission429Enabled() && isRetryableDatabaseAdmissionError(err) {
				slog.Info("retryable RLS tx commit failure", fieldProjectID, projectID, fieldError, err)
				respondDatabaseAdmission429(w, r)
				return
			}
			respondServerError(w, r, "security context commit failed", err)
			return
		}
		hooks.runCommit(context.Background())
		bw.FlushTo(w)
	})
}

// isReadMethod reports whether a request with this method only reads.
func isReadMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	default:
		return false
	}
}

// readFromAnalyticsPool moves the reads of the request to the analytics pool, so
// a slow report holds no connection that triggers and other reads need. The
// reads stay held to the request's project.
func (s *Server) readFromAnalyticsPool(next http.Handler) http.Handler {
	if s.analyticsDB == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r.WithContext(store.ContextReadingFrom(r.Context(), s.analyticsDB)))
	})
}

// serveProjectRead runs a request that only reads. It opens no transaction: the
// store sends each statement with the project in one round trip, so row level
// security applies and no connection is held between statements. A statement
// that writes, such as an audit event, commits on its own.
func (s *Server) serveProjectRead(w http.ResponseWriter, r *http.Request, next http.Handler, projectID string) {
	ctx, reads := store.ContextWithReadScope(r.Context(), projectID, databaseAdmissionOperationTimeout)
	bw := newBufferedResponseWriter(maxRLSBufferedResponseBytes)
	defer bw.release()
	next.ServeHTTP(bw, r.WithContext(ctx))

	// A statement that got no connection may be missing from any response the
	// handler built, so the caller is told to retry.
	if reads.Saturated() && s.databaseAdmission429Enabled() {
		slog.Info("retryable read: no database connection", fieldProjectID, projectID)
		respondDatabaseAdmission429(w, r)
		return
	}
	// A success built over a failed statement may be missing what it read. An
	// error answer is the handler's own and stands.
	if err := reads.Failure(); err != nil && bw.status < http.StatusBadRequest {
		s.refuseFailedRead(w, r, projectID, err)
		return
	}
	if err := bw.Err(); err != nil {
		respondError(w, r, http.StatusRequestEntityTooLarge, err.Error())
		return
	}
	bw.FlushTo(w)
}

// refuseFailedRead answers a read whose handler reported success although a
// statement of it failed. That is a bug in the handler, so it is logged and
// counted.
func (s *Server) refuseFailedRead(w http.ResponseWriter, r *http.Request, projectID string, err error) {
	ctx := r.Context()
	if s.ignoredReadFailures != nil {
		s.ignoredReadFailures.Add(ctx, 1)
	}
	if s.databaseAdmission429Enabled() && isRetryableDatabaseAdmissionError(err) {
		slog.InfoContext(ctx, "retryable read: ignored statement failure",
			fieldProjectID, projectID, fieldPath, r.URL.Path, fieldError, err)
		respondDatabaseAdmission429(w, r)
		return
	}
	slog.ErrorContext(ctx, "read answered success over a failed statement",
		fieldProjectID, projectID, fieldPath, r.URL.Path, fieldError, err)
	// The cause is not read: whatever the statement was refused for, the fault is
	// the handler that ignored it.
	respondError(w, r, http.StatusInternalServerError, "failed to read")
}

const (
	maxRLSBufferedResponseBytes       = 16 << 20
	databaseAdmissionOperationTimeout = 250 * time.Millisecond
	// requestCommitTimeout is how long a request waits for its commit. A disk or a standby that
	// stalls for a moment makes commits late, not lost.
	requestCommitTimeout = 10 * time.Second
)

// txRollbackTimeout bounds a rollback that runs after the request context may
// be gone. A rollback on a canceled context fails inside pgx and closes the
// connection, so the pool would lose it instead of reusing it.
const txRollbackTimeout = 2 * time.Second

// rollbackDetached rolls the transaction back on a context that survives the
// request's cancellation, and logs a failure that is not a cancellation.
func rollbackDetached(ctx context.Context, tx interface {
	Rollback(ctx context.Context) error
}, reason string,
) {
	rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), txRollbackTimeout)
	defer cancel()
	if rbErr := tx.Rollback(rbCtx); rbErr != nil && !errors.Is(rbErr, context.Canceled) {
		slog.Warn("failed to rollback RLS tx "+reason, fieldError, rbErr)
	}
}

var errRLSBufferedResponseTooLarge = errors.New("response too large")

func bypassRLSTxBuffer(r *http.Request) bool {
	if r.URL == nil {
		return false
	}
	if r.Method == http.MethodGet && r.URL.Path == "/v2/audit-events/export" {
		return true
	}
	if r.Method != http.MethodPost {
		return false
	}
	// A sync also waits on a customer's address, for its describe call, and opens its own transaction after it.
	return isCustomerTestCallPath(r.URL.Path) || r.URL.Path == syncPath
}

// isCustomerTestCallPath matches the routes that call a customer's address and wait for
// the answer: /v2/webhook-subscriptions/test, /v2/webhook-subscriptions/{webhook_subscription_id}/test and
// /v2/jobs/{job_id}/endpoint/verify. The wait lasts up to the client timeout, so they run
// outside the request transaction instead of holding a connection.
func isCustomerTestCallPath(path string) bool {
	return path == "/v2/webhook-subscriptions/test" ||
		isPathOfOne(path, "/v2/webhook-subscriptions/", "/test") ||
		isPathOfOne(path, "/v2/jobs/", "/endpoint/verify")
}

// isPathOfOne reports whether path is prefix, one segment, and suffix.
func isPathOfOne(path, prefix, suffix string) bool {
	id, ok := strings.CutPrefix(path, prefix)
	if !ok {
		return false
	}
	id, ok = strings.CutSuffix(id, suffix)
	return ok && id != "" && !strings.Contains(id, "/")
}

// maxPooledResponseBytes is the largest buffer kept for a later response, so one
// large response does not hold its memory after it is sent.
const maxPooledResponseBytes = 256 << 10

var responseBuffers = sync.Pool{New: func() any { return new(bytes.Buffer) }}

type bufferedResponseWriter struct {
	header      http.Header
	body        *bytes.Buffer
	status      int
	wroteHeader bool
	maxBytes    int
	err         error
}

// newBufferedResponseWriter takes its buffer from a pool. The caller releases
// it after the response is sent.
func newBufferedResponseWriter(maxBytes int) *bufferedResponseWriter { //nolint:unparam // The call site names the bound it buffers under.
	body, ok := responseBuffers.Get().(*bytes.Buffer)
	if !ok {
		body = new(bytes.Buffer)
	}
	return &bufferedResponseWriter{header: make(http.Header), body: body, status: http.StatusOK, maxBytes: maxBytes}
}

func (w *bufferedResponseWriter) Header() http.Header {
	return w.header
}

func (w *bufferedResponseWriter) WriteHeader(statusCode int) {
	if w.wroteHeader {
		return
	}
	w.status = statusCode
	w.wroteHeader = true
}

func (w *bufferedResponseWriter) Write(p []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	if w.maxBytes > 0 && w.body.Len()+len(p) > w.maxBytes {
		w.err = fmt.Errorf("%w: buffered response exceeds %d bytes", errRLSBufferedResponseTooLarge, w.maxBytes)
		return 0, w.err
	}
	return w.body.Write(p)
}

func (w *bufferedResponseWriter) Err() error {
	return w.err
}

func (w *bufferedResponseWriter) FlushTo(dst http.ResponseWriter) {
	for key, values := range w.header {
		for _, value := range values {
			dst.Header().Add(key, value)
		}
	}
	dst.WriteHeader(w.status)
	_, _ = dst.Write(w.body.Bytes())
}

// release returns the buffer. The writer must not be used afterwards.
func (w *bufferedResponseWriter) release() {
	if w.body != nil && w.body.Cap() <= maxPooledResponseBytes {
		w.body.Reset()
		responseBuffers.Put(w.body)
	}
	w.body = nil
}

// apiVersionHeader injects X-API-Version into every response.
func apiVersionHeader(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Api-Version", apiVersion)
		next.ServeHTTP(w, r)
	})
}

type resolvedRateLimit struct {
	limit      int
	windowSecs int
	key        string
	err        error
}

// resolveRateLimit determines the applicable rate limit by cascading through:
// API key override → project quota → global defaults → person. A caller that none of them limits has no limit: the
// request has signed in, and the limit of an address is for those that have not.
func (s *Server) resolveRateLimit(ctx context.Context, r *http.Request, projectID, apiKeyID string) resolvedRateLimit {
	// 1. Try API key-level rate limit (from context, no DB hit).
	if apiKeyID != "" {
		if apiKey, ok := ctx.Value(ctxAuthKeyObjKey).(*domain.APIKey); ok && apiKeyHasRateLimit(apiKey) {
			return resolvedRateLimit{limit: apiKey.RateLimitRequests, windowSecs: apiKey.RateLimitWindowSecs, key: "rl:apikey:" + apiKeyID}
		}
	}

	// 2. Fall back to project quota rate limit.
	if own := s.projectQuotaRateLimit(ctx, projectID); own.err != nil || own.limit > 0 {
		return own
	}

	// 3. Fall back to global default rate limit per API key.
	if apiKeyID != "" && s.config.DefaultAPIKeyRateLimit > 0 {
		return resolvedRateLimit{limit: s.config.DefaultAPIKeyRateLimit, windowSecs: s.config.DefaultAPIKeyRateWindowSecs, key: "rl:apikey:" + apiKeyID}
	}

	// 4. A person has the default of a key, in a bucket of their own.
	if sessionIDFromContext(ctx) != "" {
		return s.personRateLimit(ctx, projectID)
	}

	// 5. Fall back to global default rate limit per project.
	if projectID != "" && s.config.DefaultAPIKeyRateLimit > 0 {
		return resolvedRateLimit{limit: s.config.DefaultAPIKeyRateLimit, windowSecs: s.config.DefaultAPIKeyRateWindowSecs, key: "rl:project:" + projectID}
	}

	return resolvedRateLimit{}
}

// projectQuotaRateLimit is the limit that a project has of its own, and an error when that cannot be read: the default
// could be far above what the project may send.
func (s *Server) projectQuotaRateLimit(ctx context.Context, projectID string) resolvedRateLimit {
	if projectID == "" || s.quotaCache == nil {
		return resolvedRateLimit{}
	}
	quota, err := s.quotaCache.Get(ctx, projectID)
	if err != nil {
		return resolvedRateLimit{err: err}
	}
	if !projectQuotaHasRateLimit(quota) {
		return resolvedRateLimit{}
	}
	return resolvedRateLimit{limit: quota.RateLimitRequests, windowSecs: quota.RateLimitWindowSecs, key: "rl:project:" + projectID} //nolint:nilaway // projectQuotaHasRateLimit is false for a nil quota
}

// personRateLimit counts a signed-in person by their id, because everyone behind a dashboard shares one address.
func (s *Server) personRateLimit(ctx context.Context, projectID string) resolvedRateLimit {
	person := "rl:" + personBucket + actorFromContext(ctx)
	if projectID != "" && s.config.DefaultAPIKeyRateLimit > 0 {
		return resolvedRateLimit{limit: s.config.DefaultAPIKeyRateLimit, windowSecs: s.config.DefaultAPIKeyRateWindowSecs, key: person}
	}
	if s.config.RateLimitRequests > 0 {
		return resolvedRateLimit{limit: s.config.RateLimitRequests, windowSecs: s.addressRateLimitWindowSecs(), key: person}
	}
	return resolvedRateLimit{}
}

func apiKeyHasRateLimit(apiKey *domain.APIKey) bool {
	return apiKey != nil && apiKey.RateLimitRequests > 0 && apiKey.RateLimitWindowSecs > 0
}

func projectQuotaHasRateLimit(quota *store.RunLimits) bool {
	return quota != nil && quota.RateLimitRequests > 0 && quota.RateLimitWindowSecs > 0
}

// auditVerifyRateLimit enforces a per-project rate limit on the audit chain
// verify endpoint. The default of 1 req/project/60s is plenty for SOC 2
// evidence generation while still preventing a single tenant from
// dominating verifier compute (chain replay is O(events) per call). When
// no rate limiter is configured (test paths or RedisClient absent) the
// middleware is a no-op so unit tests continue to pass.
//
// Internal-secret callers bypass: operations / smoke tests need to
// verify on demand without bumping into the per-tenant quota.
const (
	auditVerifyRateLimitRequests   = 1
	auditVerifyRateLimitWindowSecs = 60
)

func (s *Server) auditVerifyRateLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.rateLimiter == nil {
			next.ServeHTTP(w, r)
			return
		}
		ctx := r.Context()
		if isInternalCaller(ctx) {
			next.ServeHTTP(w, r)
			return
		}
		projectID := projectIDFromContext(ctx)
		if projectID == "" {
			next.ServeHTTP(w, r)
			return
		}
		key := "rl:audit_verify:" + projectID
		window := time.Duration(auditVerifyRateLimitWindowSecs) * time.Second
		result, rlErr := s.rateLimiter.AllowStrict(ctx, key, auditVerifyRateLimitRequests, window)
		if rlErr != nil {
			slog.Error("audit verify rate limiter error, failing closed",
				fieldKey, key, fieldError, rlErr)
			respondError(w, r, http.StatusServiceUnavailable, "rate limit service unavailable")
			return
		}
		w.Header().Set("X-Ratelimit-Limit", strconv.Itoa(auditVerifyRateLimitRequests))
		w.Header().Set("X-Ratelimit-Remaining", strconv.Itoa(result.Remaining))
		if !result.Allowed {
			w.Header().Set(headerRetryAfter, strconv.Itoa(auditVerifyRateLimitWindowSecs))
			respondError(w, r, http.StatusTooManyRequests, "audit verify rate limit exceeded")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// projectRateLimit enforces per-API-key and per-project rate limits using Redis.
func (s *Server) projectRateLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.rateLimiter == nil {
			next.ServeHTTP(w, r)
			return
		}

		ctx := r.Context()

		if isInternalCaller(ctx) {
			next.ServeHTTP(w, r)
			return
		}

		projectID := projectIDFromContext(ctx)
		base := s.resolveRateLimit(ctx, r, projectID, apiKeyIDFromContext(ctx))
		if base.err != nil {
			slog.Error("the limits of a project cannot be read, refusing its request", fieldProjectID, projectID, fieldError, base.err)
			respondError(w, r, http.StatusServiceUnavailable, "the limits of the project cannot be read, try again")
			return
		}

		count := s.countRateLimits(ctx, base, projectID)
		if count.counted {
			w.Header().Set("X-Ratelimit-Limit", strconv.Itoa(count.limit))
			w.Header().Set("X-Ratelimit-Remaining", strconv.Itoa(count.remaining))
		}
		if count.refused {
			w.Header().Set(headerRetryAfter, strconv.Itoa(count.windowSecs))
			respondError(w, r, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}

		next.ServeHTTP(w, r)
	})
}

// rateLimitCount is what counting a request in its rate limit buckets decided: the bucket that refused it, or
// else the tightest bucket it was counted in.
type rateLimitCount struct {
	counted, refused             bool
	limit, remaining, windowSecs int
}

// countRateLimits counts a request in the buckets of base and of the project's configured limit, and stops at the
// first bucket that refuses it.
func (s *Server) countRateLimits(ctx context.Context, base resolvedRateLimit, projectID string) rateLimitCount {
	var count rateLimitCount
	first, second, buckets := s.applyConfigRateLimit(base, projectID)
	for i := range buckets {
		rl := first
		if i == 1 {
			rl = second
		}
		result := s.rateLimiter.AllowOrLocal(ctx, rl.key, rl.limit, time.Duration(rl.windowSecs)*time.Second)
		if !result.Allowed {
			return rateLimitCount{counted: true, refused: true, limit: rl.limit, remaining: result.Remaining, windowSecs: rl.windowSecs}
		}
		if !count.counted || result.Remaining < count.remaining {
			count = rateLimitCount{counted: true, limit: rl.limit, remaining: result.Remaining, windowSecs: rl.windowSecs}
		}
	}
	return count
}

// limitWorkflowStep counts a request of the workflow step routes in the rate limit of the run's project, which
// the call token names; the routes read the token in their handler, so this runs there and not as middleware.
// Only the project's buckets count it: a workflow endpoint saves for every run of its project from a few addresses. It returns how
// long to wait when the request is refused, and an error when the plan cannot be read (refused, fail closed).
func (s *Server) limitWorkflowStep(ctx context.Context, r *http.Request, projectID string) (time.Duration, error) {
	if s.rateLimiter == nil || projectID == "" {
		return 0, nil
	}
	base := s.resolveRateLimit(ctx, r, projectID, "")
	if base.err != nil {
		slog.ErrorContext(ctx, "rate limit plan lookup failed, failing closed", fieldError, base.err)
		return 0, fmt.Errorf("rate limit plan of project: %w", base.err)
	}
	if !strings.HasPrefix(base.key, "rl:project:") {
		base = resolvedRateLimit{}
	}
	count := s.countRateLimits(ctx, base, projectID)
	if !count.refused {
		return 0, nil
	}
	return time.Duration(max(count.windowSecs, 1)) * time.Second, nil
}

// applyConfigRateLimit returns the buckets a request is counted in, as the
// first and optional second bucket. Without a configured project limit it is
// the resolved limit alone, or no bucket when that is unlimited. With one, the
// configured limit is the project's limit and replaces the quota and default
// project limits (REST-106). A limit set on the caller's own key may lower it
// but never raise it (REST-108): the key keeps its own bucket only when it is
// the tighter of the two.
func (s *Server) applyConfigRateLimit(base resolvedRateLimit, projectID string) (first, second resolvedRateLimit, count int) {
	cfg, ok := s.configRateLimit(projectID)
	if !ok {
		if base.limit == 0 {
			return resolvedRateLimit{}, resolvedRateLimit{}, 0
		}
		return base, resolvedRateLimit{}, 1
	}
	if strings.HasPrefix(base.key, "rl:apikey:") && base.limit > 0 && base.windowSecs > 0 {
		keyPerMinute := (base.limit*60 + base.windowSecs - 1) / base.windowSecs
		if keyPerMinute < cfg.limit {
			return cfg, base, 2
		}
	}
	return cfg, resolvedRateLimit{}, 1
}

// addressRateLimitWindowSecs is RATE_LIMIT_WINDOW in whole seconds, the unit the request limiter counts in.
// A window under a second counts as one second, and no window as a minute.
func (s *Server) addressRateLimitWindowSecs() int {
	window := s.config.RateLimitWindow
	if window <= 0 {
		window = time.Minute
	}
	return int(math.Ceil(window.Seconds()))
}

// configRateLimit is the REST request limit that USAGE_LIMITS sets for the project, counted
// per minute. The second result is false when the project has none.
func (s *Server) configRateLimit(projectID string) (resolvedRateLimit, bool) {
	if s.usageReader == nil || projectID == "" {
		return resolvedRateLimit{}, false
	}
	rl := s.usageReader.RESTRateLimit(projectID, 0)
	if !rl.Limited || rl.PerMinute <= 0 {
		return resolvedRateLimit{}, false
	}
	return resolvedRateLimit{
		limit:      int(min(rl.PerMinute, math.MaxInt32)),
		windowSecs: int(time.Minute.Seconds()),
		key:        "rl:project:" + projectID,
	}, true
}

// sensitiveQueryKeywords is the set of substrings that, when present
// in a query parameter name (case-insensitive), trigger value
// redaction in sanitizeQuery. Stored in a map for O(1) substring
// containment checks (still linear over the small keyword set, but no
// allocation per lookup) and unexported so callers cannot mutate it
// at runtime. The list intentionally over-redacts: false positives
// (e.g. an "author" or "design" param) only cost log fidelity, while
// false negatives leak credentials into logs and traces.
var sensitiveQueryKeywords = [...]string{
	"secret",
	"password",
	"token",
	fieldKey,
	fieldAuth,
	"credential",
	"sig",
	fieldJWT,
	"bearer",
	"hmac",
	"nonce",
	"csrf",
	"state",
	"code_verifier",
	"code_challenge",
	"session",
}

// containsSensitiveKeyword reports whether name contains any of the
// configured credential keywords (case-insensitive). Keyword order is
// irrelevant: containment is commutative across keywords.
func containsSensitiveKeyword(name string) bool {
	lower := strings.ToLower(name)
	for _, kw := range sensitiveQueryKeywords {
		if strings.Contains(lower, kw) {
			return true
		}
	}
	return false
}

// sanitizeQuery returns a query parameter string with values for any
// param whose name contains a credential keyword replaced by
// "[REDACTED]". Param names are emitted in sorted order so identical
// inputs produce byte-identical outputs: log/trace consumers can
// dedupe and tests can assert on exact strings.
func sanitizeQuery(params map[string][]string) string {
	if len(params) == 0 {
		return ""
	}
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	var sb strings.Builder
	first := true
	for _, k := range keys {
		redact := containsSensitiveKeyword(k)
		for _, v := range params[k] {
			if !first {
				sb.WriteByte('&')
			}
			first = false
			sb.WriteString(k)
			sb.WriteByte('=')
			if redact {
				sb.WriteString("[REDACTED]")
			} else {
				sb.WriteString(v)
			}
		}
	}
	return sb.String()
}
