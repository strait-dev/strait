package grpc

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"regexp"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/ratelimit"
	"strait/internal/store"
)

type grpcContextKey string

const (
	grpcAPIKeyMaxLength = 128

	grpcCtxProjectIDKey     grpcContextKey = "grpc_project_id"
	grpcCtxOrgIDKey         grpcContextKey = "grpc_org_id"
	grpcCtxAPIKeyIDKey      grpcContextKey = "grpc_api_key_id"         //nolint:gosec // not a credential; context-key name
	grpcCtxAPIKeyKey        grpcContextKey = "grpc_api_key"            //nolint:gosec // not a credential; context-key name
	grpcCtxAPIKeyExpiresKey grpcContextKey = "grpc_api_key_expires_at" //nolint:gosec // context key label, not a credential
	grpcCtxEnvironmentIDKey grpcContextKey = "grpc_environment_id"
)

var grpcAPIKeyPattern = regexp.MustCompile(`^strait_[A-Za-z0-9]+$`)

type grpcAuthLimiter interface {
	IsBlockedScoped(ctx context.Context, ip, scope string) (bool, time.Duration)
	RecordFailureScoped(ctx context.Context, ip, scope string)
	ResetScoped(ctx context.Context, ip, scope string)
}

type apiKeyResolver interface {
	LookupAPIKeyByHash(ctx context.Context, keyHash string) (*domain.APIKey, error)
}

type apiKeyResolverFunc func(context.Context, string) (*domain.APIKey, error)

func (f apiKeyResolverFunc) LookupAPIKeyByHash(ctx context.Context, keyHash string) (*domain.APIKey, error) {
	if f == nil {
		return nil, store.ErrAPIKeyNotFound
	}
	return f(ctx, keyHash)
}

func queryAPIKeyResolver(q *store.Queries) apiKeyResolver {
	if q == nil {
		return nil
	}
	// The project a key belongs to is not known until the key is found, so the
	// lookup names the credential reason. Every statement after it runs under
	// the project the key resolved to (see withAPIKeyContext).
	return apiKeyResolverFunc(func(ctx context.Context, keyHash string) (*domain.APIKey, error) {
		return q.GetAPIKeyByHash(store.PlatformContext(ctx, store.PlatformCredential), keyHash)
	})
}

func resolveAPIKeyFromContextWithLimit(ctx context.Context, q *store.Queries, limiter grpcAuthLimiter) (*domain.APIKey, error) {
	return resolveAPIKeyFromContextWithLimitAndResolver(ctx, queryAPIKeyResolver(q), limiter)
}

func resolveAPIKeyFromContextWithLimitAndResolver(ctx context.Context, resolver apiKeyResolver, limiter grpcAuthLimiter) (*domain.APIKey, error) {
	if limiter == nil {
		return resolveAPIKeyFromContextWithResolver(ctx, resolver)
	}

	ip := grpcPeerIP(ctx)
	check := ratelimit.Check(ctx, limiter, ip, ratelimit.AuthScopeGRPCWorker)
	if check.Blocked {
		return nil, status.Errorf(codes.ResourceExhausted, "too many failed authentication attempts; retry after %s", check.RetryAfter.Truncate(time.Second))
	}

	apiKey, err := resolveAPIKeyFromContextWithResolver(ctx, resolver)
	if err != nil {
		// A store outage is not a bad credential: it must not push the address
		// toward the failure block.
		if status.Code(err) != codes.Unavailable {
			limiter.RecordFailureScoped(ctx, ip, ratelimit.AuthScopeGRPCWorker)
		}
		return nil, err
	}
	ratelimit.Succeed(ctx, limiter, ip, ratelimit.AuthScopeGRPCWorker, check)
	return apiKey, nil
}

func grpcPeerIP(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !grpcPeerHasAddress(ok, p) {
		return wordUnknown
	}
	addr := p.Addr.String() //nolint:nilaway // grpcPeerHasAddress has checked p.Addr
	host, _, err := net.SplitHostPort(addr)
	if err == nil && host != "" {
		return host
	}
	if addr != "" {
		return addr
	}
	return wordUnknown
}

func grpcPeerHasAddress(ok bool, p *peer.Peer) bool {
	return ok && p != nil && p.Addr != nil
}

// resolveAPIKeyFromContext extracts the Bearer token from the gRPC metadata
// attached to ctx, resolves it against the API key store, validates its
// lifecycle (revoked, expired), and returns the key. On any failure it
// returns a gRPC status error suitable for returning directly from a handler.
//
//nolint:unparam // q is exercised by integration tests and legacy callers.
func resolveAPIKeyFromContext(ctx context.Context, q *store.Queries) (*domain.APIKey, error) {
	return resolveAPIKeyFromContextWithResolver(ctx, queryAPIKeyResolver(q))
}

func resolveAPIKeyFromContextWithResolver(ctx context.Context, resolver apiKeyResolver) (*domain.APIKey, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing metadata")
	}

	vals := md.Get("authorization")
	if len(vals) == 0 {
		return nil, status.Error(codes.Unauthenticated, "missing authorization header")
	}

	authHeader := vals[0]
	if !strings.HasPrefix(authHeader, "Bearer ") {
		return nil, status.Error(codes.Unauthenticated, "invalid authorization format")
	}

	rawKey := strings.TrimPrefix(authHeader, "Bearer ")
	if !validGRPCAPIKeyFormat(rawKey) {
		return nil, status.Error(codes.Unauthenticated, "invalid api key")
	}
	keyHash := hashGRPCAPIKey(rawKey)

	if resolver == nil {
		return nil, status.Error(codes.Unauthenticated, "invalid api key")
	}
	apiKey, err := resolver.LookupAPIKeyByHash(ctx, keyHash)
	if err != nil {
		if errors.Is(err, store.ErrAPIKeyNotFound) {
			return nil, status.Error(codes.Unauthenticated, "invalid api key")
		}
		// The store could not answer. Fail closed with a retryable status so
		// a healthy worker backs off and reconnects, instead of an
		// unauthenticated answer it would treat as a permanent refusal.
		slog.Warn("grpc worker auth lookup failed", fieldError, err)
		return nil, status.Error(codes.Unavailable, "authentication temporarily unavailable; retry")
	}
	if apiKey == nil {
		return nil, status.Error(codes.Unauthenticated, "invalid api key")
	}

	if err := validateWorkerAPIKey(apiKey); err != nil {
		return nil, err
	}

	return apiKey, nil
}

func validGRPCAPIKeyFormat(rawKey string) bool {
	if !grpcAPIKeyLengthValid(rawKey) {
		return false
	}
	return grpcAPIKeyPattern.MatchString(rawKey)
}

func grpcAPIKeyLengthValid(rawKey string) bool {
	return rawKey != "" && len(rawKey) <= grpcAPIKeyMaxLength
}

func validateWorkerAPIKey(apiKey *domain.APIKey) error {
	if apiKey == nil {
		return status.Error(codes.Unauthenticated, "invalid api key")
	}

	// Lifecycle failures return a single, uniform Unauthenticated message so a
	// caller holding a revoked/expired/grace-ended key cannot distinguish it from
	// a never-valid one (which would confirm the key was once real). The specific
	// reason is logged server-side for operator forensics.
	now := time.Now()
	if apiKey.RevokedAt != nil {
		slog.Warn("grpc worker auth rejected", "reason", "revoked", "api_key_id", apiKey.ID)
		return status.Error(codes.Unauthenticated, "invalid api key")
	}
	if apiKey.ExpiredAt(now) {
		slog.Warn("grpc worker auth rejected", "reason", "expired", "api_key_id", apiKey.ID)
		return status.Error(codes.Unauthenticated, "invalid api key")
	}
	if apiKey.GraceEndedAt(now) {
		slog.Warn("grpc worker auth rejected", "reason", "rotation_grace_ended", "api_key_id", apiKey.ID)
		return status.Error(codes.Unauthenticated, "invalid api key")
	}

	// A session is scoped to the project of its key. A key that names none
	// has no scope to bind, so it is refused rather than left unscoped.
	if apiKey.ProjectID == "" {
		slog.Warn("grpc worker auth rejected", "reason", "no_project", "api_key_id", apiKey.ID)
		return status.Error(codes.Unauthenticated, "invalid api key")
	}

	// Worker connection requires the workers:connect scope.
	if !apiKeyAllowsWorkerConnections(apiKey) {
		return status.Error(codes.PermissionDenied, "api key does not allow worker connections")
	}
	return nil
}

func apiKeyAllowsWorkerConnections(apiKey *domain.APIKey) bool {
	if apiKey == nil {
		return false
	}
	return domain.HasScope(apiKey.Scopes, domain.ScopeWorkersConnect)
}

// hashGRPCAPIKey returns the SHA-256 hex digest of the raw API key string via
// the shared crypto.HashAPIKey, so worker-plane hashing cannot diverge from the
// HTTP API layer.
func hashGRPCAPIKey(key string) string {
	return crypto.HashAPIKey(key)
}

// withAPIKeyContext enriches ctx with the resolved API key's project and org IDs
// and scopes every statement run under it to that project: a worker session
// reaches the rows of the project its credential grants and no others.
func withAPIKeyContext(ctx context.Context, apiKey *domain.APIKey) context.Context {
	ctx = store.ProjectScopedContext(ctx, apiKey.ProjectID)
	ctx = context.WithValue(ctx, grpcCtxProjectIDKey, apiKey.ProjectID)
	ctx = context.WithValue(ctx, grpcCtxAPIKeyIDKey, apiKey.ID)
	ctx = context.WithValue(ctx, grpcCtxAPIKeyKey, apiKey)
	if expiresAt, ok := workerAPIKeyExpiresAt(apiKey); ok {
		ctx = context.WithValue(ctx, grpcCtxAPIKeyExpiresKey, expiresAt)
	}
	if apiKey.OrgID != "" {
		ctx = context.WithValue(ctx, grpcCtxOrgIDKey, apiKey.OrgID)
	}
	if apiKey.EnvironmentID != "" {
		ctx = context.WithValue(ctx, grpcCtxEnvironmentIDKey, apiKey.EnvironmentID)
	}
	configureGRPCSentryAPIKeyScope(ctx)
	return ctx
}

func workerAPIKeyExpiresAt(apiKey *domain.APIKey) (time.Time, bool) {
	if apiKey == nil {
		return time.Time{}, false
	}
	var expiresAt time.Time
	var ok bool
	if apiKey.ExpiresAt != nil {
		expiresAt = *apiKey.ExpiresAt
		ok = true
	}
	if apiKey.GraceExpiresAt != nil && (!ok || apiKey.GraceExpiresAt.Before(expiresAt)) {
		expiresAt = *apiKey.GraceExpiresAt
		ok = true
	}
	return expiresAt, ok
}

// ProjectIDFromContext extracts the project ID set by withAPIKeyContext.
func ProjectIDFromContext(ctx context.Context) (string, error) {
	v, ok := ctx.Value(grpcCtxProjectIDKey).(string)
	if !ok || v == "" {
		return "", errors.New("project_id not found in context")
	}
	return v, nil
}

// OrgIDFromContext extracts the org ID set by withAPIKeyContext (may be empty).
func OrgIDFromContext(ctx context.Context) string {
	v, _ := ctx.Value(grpcCtxOrgIDKey).(string)
	return v
}

// EnvironmentIDFromContext extracts the environment ID set by withAPIKeyContext.
func EnvironmentIDFromContext(ctx context.Context) string {
	v, _ := ctx.Value(grpcCtxEnvironmentIDKey).(string)
	return v
}

// APIKeyFromContext extracts the resolved APIKey set by withAPIKeyContext.
func APIKeyFromContext(ctx context.Context) (*domain.APIKey, bool) {
	v, ok := ctx.Value(grpcCtxAPIKeyKey).(*domain.APIKey)
	return v, ok
}

func APIKeyExpiresAtFromContext(ctx context.Context) (time.Time, bool) {
	v, ok := ctx.Value(grpcCtxAPIKeyExpiresKey).(time.Time)
	return v, ok
}
