//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package workers

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

type fakePeerAddr string

func (a fakePeerAddr) Network() string { return "test" }

func (a fakePeerAddr) String() string { return string(a) }

// TestHashGRPCAPIKey verifies that the worker plane stores and looks up the same
// hash as the HTTP API.
func TestHashGRPCAPIKey(t *testing.T) {
	t.Parallel()

	key := "sk_test_abc123"

	assert.Equal(t, crypto.HashAPIKey(key), hashGRPCAPIKey(key))
}

// TestHashGRPCAPIKey_Deterministic verifies that the same key always hashes the same way.
func TestHashGRPCAPIKey_Deterministic(t *testing.T) {
	t.Parallel()

	key := "my-secret-key"
	h1 := hashGRPCAPIKey(key)
	h2 := hashGRPCAPIKey(key)
	assert.Equal(t,
		h2, h1)
}

// TestProjectIDFromContext_HappyPath verifies extraction after withAPIKeyContext.
func TestProjectIDFromContext_HappyPath(t *testing.T) {
	t.Parallel()

	apiKey := &domain.APIKey{
		ID:        "key-1",
		ProjectID: "proj-abc",
		OrgID:     "org-xyz",
	}
	ctx := withAPIKeyContext(context.Background(), apiKey)

	projectID, err := ProjectIDFromContext(ctx)
	require.NoError(t, err)
	assert.Equal(t,
		"proj-abc", projectID,
	)
}

// TestProjectIDFromContext_Missing verifies error when project ID is absent from context.
func TestProjectIDFromContext_Missing(t *testing.T) {
	t.Parallel()

	_, err := ProjectIDFromContext(context.Background())
	require.Error(
		t, err)
}

// TestOrgIDFromContext_Present verifies org ID is extracted correctly when set.
func TestOrgIDFromContext_Present(t *testing.T) {
	t.Parallel()

	apiKey := &domain.APIKey{ID: "k", ProjectID: "p", OrgID: "org-1"}
	ctx := withAPIKeyContext(context.Background(), apiKey)

	orgID := OrgIDFromContext(ctx)
	assert.Equal(t,
		"org-1", orgID)
}

// TestOrgIDFromContext_Empty verifies empty string returned when org not set.
func TestOrgIDFromContext_Empty(t *testing.T) {
	t.Parallel()

	apiKey := &domain.APIKey{ID: "k", ProjectID: "p", OrgID: ""}
	ctx := withAPIKeyContext(context.Background(), apiKey)

	orgID := OrgIDFromContext(ctx)
	assert.Empty(t,
		orgID)
}

// TestAPIKeyFromContext_HappyPath verifies that the full APIKey is retrievable.
func TestAPIKeyFromContext_HappyPath(t *testing.T) {
	t.Parallel()

	apiKey := &domain.APIKey{ID: "key-42", ProjectID: "proj-x"}
	ctx := withAPIKeyContext(context.Background(), apiKey)

	got, ok := APIKeyFromContext(ctx)
	require.True(t,
		ok)
	assert.Equal(t,
		"key-42", got.ID,
	)
}

func TestEnvironmentIDFromContext_Present(t *testing.T) {
	t.Parallel()

	apiKey := &domain.APIKey{ID: "key-42", ProjectID: "proj-x", EnvironmentID: "env-prod"}
	ctx := withAPIKeyContext(context.Background(), apiKey)
	require.Equal(
		t, "env-prod", EnvironmentIDFromContext(
			ctx))
}

// TestAPIKeyFromContext_Missing verifies (nil, false) when context has no API key.
func TestAPIKeyFromContext_Missing(t *testing.T) {
	t.Parallel()

	_, ok := APIKeyFromContext(context.Background())
	assert.False(t,
		ok)
}

// resolveAPIKeyFromContext tests require a real store.Queries (DB-backed). We test the
// metadata extraction and header parsing logic through a table-driven approach using
// the exported helpers that cover the pure logic paths.

// TestResolveAPIKey_MissingMetadata_WRK002 verifies that missing gRPC metadata returns Unauthenticated.
func TestResolveAPIKey_MissingMetadata_WRK002(t *testing.T) {
	t.Parallel()

	// No metadata attached: resolveAPIKeyFromContext must return Unauthenticated.
	ctx := context.Background()
	_, err := resolveAPIKeyFromContext(ctx, nil)
	require.Error(
		t, err)

	s, ok := status.FromError(err)
	require.True(t,
		ok)
	assert.Equal(t,
		codes.Unauthenticated,
		s.Code(),
	)
}

// TestResolveAPIKey_MissingAuthorizationHeader verifies error for missing authorization header.
func TestResolveAPIKey_MissingAuthorizationHeader(t *testing.T) {
	t.Parallel()

	md := metadata.Pairs("x-other", "value")
	ctx := metadata.NewIncomingContext(context.Background(), md)

	_, err := resolveAPIKeyFromContext(ctx, nil)
	require.Error(
		t, err)

	s, _ := status.FromError(err)
	assert.Equal(t,
		codes.Unauthenticated,
		s.Code(),
	)
}

func TestGRPCPeerHasAddress_WRK009(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		ok   bool
		peer *peer.Peer
		want bool
	}{
		{
			name: "missing peer context",
			ok:   false,
			peer: nil,
			want: false,
		},
		{
			name: "nil peer",
			ok:   true,
			peer: nil,
			want: false,
		},
		{
			name: "nil address",
			ok:   true,
			peer: &peer.Peer{},
			want: false,
		},
		{
			name: "address present",
			ok:   true,
			peer: &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("203.0.113.20"), Port: 443}},
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, grpcPeerHasAddress(tt.ok, tt.peer))
		})
	}
}

func TestGRPCPeerIP(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		ctx  context.Context //nolint:containedctx // Each case carries the caller it runs as.
		want string
	}{
		{
			name: "missing peer context",
			ctx:  context.Background(),
			want: "unknown",
		},
		{
			name: "tcp host",
			ctx: peer.NewContext(
				context.Background(),
				&peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("203.0.113.20"), Port: 443}},
			),
			want: "203.0.113.20",
		},
		{
			name: "address string fallback",
			ctx: peer.NewContext(
				context.Background(),
				&peer.Peer{Addr: fakePeerAddr("worker.local")},
			),
			want: "worker.local",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, grpcPeerIP(tt.ctx))
		})
	}
}

// TestResolveAPIKey_InvalidAuthorizationFormat verifies error for non-Bearer prefix.
func TestResolveAPIKey_InvalidAuthorizationFormat(t *testing.T) {
	t.Parallel()

	md := metadata.Pairs("authorization", "Basic dXNlcjpwYXNz")
	ctx := metadata.NewIncomingContext(context.Background(), md)

	_, err := resolveAPIKeyFromContext(ctx, nil)
	require.Error(
		t, err)

	s, _ := status.FromError(err)
	assert.Equal(t,
		codes.Unauthenticated,
		s.Code(),
	)
}

func TestResolveAPIKey_RejectsMalformedAPIKeyBeforeStoreLookup(t *testing.T) {
	t.Parallel()

	tests := []string{
		"",
		"not-a-strait-key",
		"strait_",
		"strait_with spaces",
		"strait_" + strings.Repeat("a", grpcAPIKeyMaxLength),
	}

	for _, rawKey := range tests {
		t.Run(rawKey, func(t *testing.T) {
			t.Parallel()

			md := metadata.Pairs("authorization", "Bearer "+rawKey)
			ctx := metadata.NewIncomingContext(context.Background(), md)

			_, err := resolveAPIKeyFromContext(ctx, nil)
			require.Error(
				t, err)

			s, _ := status.FromError(err)
			assert.Equal(t,
				codes.Unauthenticated,
				s.Code(),
			)
		})
	}
}

func TestResolveAPIKeyWithResolver_RejectsUnresolvedKeys_WRK004(t *testing.T) {
	t.Parallel()

	rawKey := "strait_" + strings.Repeat("a", 32)
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+rawKey))

	tests := []struct {
		name     string
		resolver apiKeyResolver
	}{
		{
			name:     "missing resolver",
			resolver: nil,
		},
		{
			name: "resolver reports the key as unknown",
			resolver: apiKeyResolverFunc(func(context.Context, string) (*domain.APIKey, error) {
				return nil, store.ErrAPIKeyNotFound
			}),
		},
		{
			name: "resolver returns nil key",
			resolver: apiKeyResolverFunc(func(context.Context, string) (*domain.APIKey, error) {
				return nil, nil
			}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := resolveAPIKeyFromContextWithResolver(ctx, tt.resolver)
			require.Error(t, err)
			require.Nil(t, got)
			s, ok := status.FromError(err)
			require.True(t, ok)
			require.Equal(t, codes.Unauthenticated, s.Code())
		})
	}
}

func TestResolveAPIKeyWithResolver_ReturnsValidatedKey(t *testing.T) {
	t.Parallel()

	rawKey := "strait_" + strings.Repeat("b", 32)
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+rawKey))
	want := &domain.APIKey{
		ID:        "key-1",
		ProjectID: "project-1",
		Scopes:    []string{domain.ScopeWorkersConnect},
	}

	got, err := resolveAPIKeyFromContextWithResolver(ctx, apiKeyResolverFunc(func(_ context.Context, keyHash string) (*domain.APIKey, error) {
		require.Equal(t, hashGRPCAPIKey(rawKey), keyHash)
		return want, nil
	}))
	require.NoError(t, err)
	require.Same(t, want, got)
}

type fakeGRPCAuthLimiter struct {
	blocked     bool
	retryAfter  time.Duration
	blockChecks []string
	scopes      []string
	failures    []string
	resets      []string
}

func (f *fakeGRPCAuthLimiter) IsBlockedScoped(_ context.Context, ip, scope string) (bool, time.Duration) {
	f.blockChecks = append(f.blockChecks, ip)
	f.scopes = append(f.scopes, scope)
	return f.blocked, f.retryAfter
}

func (f *fakeGRPCAuthLimiter) RecordFailureScoped(_ context.Context, ip, _ string) {
	f.failures = append(f.failures, ip)
}

func (f *fakeGRPCAuthLimiter) ResetScoped(_ context.Context, ip, _ string) {
	f.resets = append(f.resets, ip)
}

func TestResolveAPIKeyFromContextWithLimit_BlockedBeforeStoreLookup_WRK008(t *testing.T) {
	t.Parallel()

	limiter := &fakeGRPCAuthLimiter{blocked: true, retryAfter: 30 * time.Second}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer strait_invalid"))
	ctx = peer.NewContext(ctx, &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("203.0.113.10"), Port: 443}})

	_, err := resolveAPIKeyFromContextWithLimit(ctx, nil, limiter)
	require.Error(
		t, err)

	s, _ := status.FromError(err)
	require.Equal(
		t, codes.ResourceExhausted,
		s.Code())
	require.Len(t, limiter.blockChecks, 1)
	require.Equal(t, "203.0.113.10", limiter.blockChecks[0])
	require.Empty(t, limiter.failures)
	require.Empty(t, limiter.resets)
}

func TestResolveAPIKeyFromContextWithLimit_RecordsMalformedAuthFailure(t *testing.T) {
	t.Parallel()

	limiter := &fakeGRPCAuthLimiter{}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer not-a-strait-key"))
	ctx = peer.NewContext(ctx, &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("198.51.100.7"), Port: 443}})

	_, err := resolveAPIKeyFromContextWithLimit(ctx, nil, limiter)
	require.Error(
		t, err)

	s, _ := status.FromError(err)
	require.Equal(
		t, codes.Unauthenticated,
		s.Code())
	require.Len(t, limiter.failures, 1)
	require.Equal(t, "198.51.100.7", limiter.failures[0])
	require.Empty(t,
		limiter.resets)
}

func TestValidGRPCAPIKeyFormat_AllowsExpectedShape_WRK003(t *testing.T) {
	t.Parallel()

	rawKey := "strait_" + strings.Repeat("a", 64)
	require.True(t,
		validGRPCAPIKeyFormat(rawKey))
}

func TestGRPCAPIKeyLengthValid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		rawKey string
		want   bool
	}{
		{
			name:   "empty key",
			rawKey: "",
			want:   false,
		},
		{
			name:   "max length",
			rawKey: strings.Repeat("a", grpcAPIKeyMaxLength),
			want:   true,
		},
		{
			name:   "over max length",
			rawKey: strings.Repeat("a", grpcAPIKeyMaxLength+1),
			want:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, tt.want, grpcAPIKeyLengthValid(tt.rawKey))
		})
	}
}

// TestAPIKey_Expired verifies that an expired key fails lifecycle validation.
// This tests the pure time comparison logic without a real store.
func TestAPIKey_Expired(t *testing.T) {
	t.Parallel()

	past := time.Now().Add(-time.Hour)
	apiKey := &domain.APIKey{
		ID:        "k",
		ProjectID: "p",
		ExpiresAt: &past,
		Scopes:    []string{domain.ScopeWorkersConnect},
	}

	err := validateWorkerAPIKey(apiKey)
	require.Error(
		t, err)

	s, _ := status.FromError(err)
	require.Equal(
		t, codes.Unauthenticated,
		s.Code())
}

// TestAPIKey_GraceExpired verifies grace period expiry detection.
func TestAPIKey_GraceExpired(t *testing.T) {
	t.Parallel()

	past := time.Now().Add(-time.Minute)
	apiKey := &domain.APIKey{
		ID:             "k",
		ProjectID:      "p",
		GraceExpiresAt: &past,
		Scopes:         []string{domain.ScopeWorkersConnect},
	}

	err := validateWorkerAPIKey(apiKey)
	require.Error(
		t, err)

	s, _ := status.FromError(err)
	require.Equal(
		t, codes.Unauthenticated,
		s.Code())
}

// TestAPIKey_Revoked verifies revocation detection.
func TestAPIKey_Revoked(t *testing.T) {
	t.Parallel()

	past := time.Now().Add(-time.Second)
	apiKey := &domain.APIKey{
		ID:        "k",
		ProjectID: "p",
		RevokedAt: &past,
		Scopes:    []string{domain.ScopeWorkersConnect},
	}

	err := validateWorkerAPIKey(apiKey)
	require.Error(t, err)

	s, ok := status.FromError(err)
	require.True(t, ok)
	require.Equal(t, codes.Unauthenticated, s.Code())
}

func TestValidateWorkerAPIKey_RequiresWorkersConnectScope(t *testing.T) {
	t.Parallel()

	apiKey := &domain.APIKey{
		ID:        "k",
		ProjectID: "p",
		Scopes:    []string{domain.ScopeJobsRead},
	}

	err := validateWorkerAPIKey(apiKey)
	require.Error(
		t, err)

	s, _ := status.FromError(err)
	require.Equal(
		t, codes.PermissionDenied,
		s.Code())
}

func TestValidateWorkerAPIKey_AllowsWorkersConnectScope_WRK007(t *testing.T) {
	t.Parallel()

	apiKey := &domain.APIKey{
		ID:        "k",
		ProjectID: "p",
		Scopes:    []string{domain.ScopeWorkersConnect},
	}
	require.NoError(t, validateWorkerAPIKey(apiKey))
}

func TestAPIKeyAllowsWorkerConnections_WRK006(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		apiKey *domain.APIKey
		want   bool
	}{
		{
			name:   "nil api key",
			apiKey: nil,
			want:   false,
		},
		{
			name:   "nil scopes",
			apiKey: &domain.APIKey{Scopes: nil},
			want:   false,
		},
		{
			name:   "empty scopes",
			apiKey: &domain.APIKey{Scopes: []string{}},
			want:   false,
		},
		{
			name:   "wrong scope",
			apiKey: &domain.APIKey{Scopes: []string{domain.ScopeJobsRead}},
			want:   false,
		},
		{
			name:   "workers connect scope",
			apiKey: &domain.APIKey{Scopes: []string{domain.ScopeWorkersConnect}},
			want:   true,
		},
		{
			name:   "wildcard scope",
			apiKey: &domain.APIKey{Scopes: []string{domain.ScopeAll}},
			want:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, apiKeyAllowsWorkerConnections(tt.apiKey))
		})
	}
}

// TestValidateWorkerAPIKey_EmptyScopesDenied: a key with no scopes never
// connects a worker.
func TestValidateWorkerAPIKey_EmptyScopesDenied(t *testing.T) {
	t.Parallel()

	for _, scopes := range [][]string{nil, {}} {
		err := validateWorkerAPIKey(&domain.APIKey{ID: "k", ProjectID: "p", Scopes: scopes})
		require.Error(t, err)
		s, _ := status.FromError(err)
		require.Equal(t, codes.PermissionDenied, s.Code())
	}
}

// TestValidateWorkerAPIKey_UniformLifecycleError is the regression guard for the
// auth error-message disclosure: revoked, expired, and grace-ended keys must all
// return the same generic Unauthenticated message so an attacker cannot
// distinguish a once-valid key from a never-valid one.
func TestValidateWorkerAPIKey_UniformLifecycleError(t *testing.T) {
	t.Parallel()

	past := time.Now().Add(-time.Hour)
	scopes := []string{domain.ScopeWorkersConnect}
	cases := []*domain.APIKey{
		{ID: "k", Scopes: scopes, RevokedAt: &past},
		{ID: "k", Scopes: scopes, ExpiresAt: &past},
		{ID: "k", Scopes: scopes, GraceExpiresAt: &past},
	}
	msgs := make([]string, 0, len(cases))
	for _, k := range cases {
		err := validateWorkerAPIKey(k)
		require.Error(t, err)
		s, _ := status.FromError(err)
		require.Equal(t, codes.Unauthenticated, s.Code())
		msgs = append(msgs, s.Message())
	}
	require.Equal(t, "invalid api key", msgs[0])
	require.Equal(t, msgs[0], msgs[1])
	require.Equal(t, msgs[0], msgs[2])
}

func TestWorkerAPIKeyExpiresAt_UsesEarliestExpiryBoundary(t *testing.T) {
	t.Parallel()

	now := time.Now()
	expiresAt := now.Add(10 * time.Minute)
	graceExpiresAt := now.Add(2 * time.Minute)
	apiKey := &domain.APIKey{
		ID:             "k",
		ProjectID:      "p",
		ExpiresAt:      &expiresAt,
		GraceExpiresAt: &graceExpiresAt,
		Scopes:         []string{domain.ScopeWorkersConnect},
	}

	got, ok := workerAPIKeyExpiresAt(apiKey)
	require.True(t,
		ok)
	require.True(t,
		got.Equal(graceExpiresAt))
}

func TestWorkerAPIKeyExpiresAt_StoresDeadlineInContext_PROTO029(t *testing.T) {
	t.Parallel()

	expiresAt := time.Now().Add(5 * time.Minute)
	ctx := withAPIKeyContext(context.Background(), &domain.APIKey{
		ID:        "k",
		ProjectID: "p",
		ExpiresAt: &expiresAt,
		Scopes:    []string{domain.ScopeWorkersConnect},
	})

	got, ok := APIKeyExpiresAtFromContext(ctx)
	require.True(t,
		ok)
	require.True(t,
		got.Equal(expiresAt))
}

func TestWorkerAPIKeyExpiresAt_NoDeadlineForNonExpiringKey(t *testing.T) {
	t.Parallel()

	apiKey := &domain.APIKey{
		ID:        "k",
		ProjectID: "p",
		Scopes:    []string{domain.ScopeWorkersConnect},
	}

	if _, ok := workerAPIKeyExpiresAt(apiKey); ok {
		require.Fail(t,

			"expected no expiry boundary")
	}
	ctx := withAPIKeyContext(context.Background(), apiKey)
	if _, ok := APIKeyExpiresAtFromContext(ctx); ok {
		require.Fail(t,

			"expected no expiry boundary in context")
	}
}

// scopeRecordingDB is a store connection that answers no query and keeps the
// context of the one it was asked.
type scopeRecordingDB struct {
	ctx context.Context //nolint:containedctx // the test reads the scope the store put on it
}

func (d *scopeRecordingDB) Exec(ctx context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
	d.ctx = ctx
	return pgconn.CommandTag{}, nil
}

func (d *scopeRecordingDB) Query(ctx context.Context, _ string, _ ...any) (pgx.Rows, error) {
	d.ctx = ctx
	return nil, pgx.ErrNoRows
}

func (d *scopeRecordingDB) QueryRow(ctx context.Context, _ string, _ ...any) pgx.Row {
	d.ctx = ctx
	return noRow{}
}

type noRow struct{}

func (noRow) Scan(...any) error { return pgx.ErrNoRows }

// TestWorkerSessionScope pins which scope each step of a worker session runs
// in: the credential lookup names the credential reason because the project is
// not known yet, and every statement after it names the project of the key.
func TestWorkerSessionScope(t *testing.T) {
	t.Parallel()

	t.Run("WRK-130 a resolved key scopes the session to its project", func(t *testing.T) {
		t.Parallel()

		ctx := withAPIKeyContext(context.Background(), &domain.APIKey{ID: "k", ProjectID: "proj-a"})
		project, ok := store.ScopedProject(ctx)
		require.True(t, ok)
		assert.Equal(t, "proj-a", project)
		_, platform := store.PlatformReasonFrom(ctx)
		assert.False(t, platform, "no platform reason survives authentication")
	})

	t.Run("WRK-130 the project of the key replaces any scope the caller arrived with", func(t *testing.T) {
		t.Parallel()

		arrived := store.PlatformContext(context.Background(), store.PlatformWorkerStream)
		ctx := withAPIKeyContext(arrived, &domain.APIKey{ID: "k", ProjectID: "proj-a"})
		_, platform := store.PlatformReasonFrom(ctx)
		assert.False(t, platform)
		project, _ := store.ScopedProject(ctx)
		assert.Equal(t, "proj-a", project)
	})

	t.Run("DB-025 the credential lookup names the credential reason, not the session's project", func(t *testing.T) {
		t.Parallel()

		db := &scopeRecordingDB{}
		resolver := queryAPIKeyResolver(store.New(db))
		inSession := withAPIKeyContext(context.Background(), &domain.APIKey{ID: "k", ProjectID: "proj-a"})

		_, err := resolver.LookupAPIKeyByHash(inSession, "hash")
		require.Error(t, err)
		reason, ok := store.PlatformReasonFrom(db.ctx)
		require.True(t, ok, "the lookup runs under a platform reason")
		assert.Equal(t, store.PlatformCredential, reason)
	})

	t.Run("WRK-005 a key that names no project is refused, so no session runs unscoped", func(t *testing.T) {
		t.Parallel()

		err := validateWorkerAPIKey(&domain.APIKey{ID: "k", Scopes: []string{domain.ScopeWorkersConnect}})
		require.Error(t, err)
		assert.Equal(t, codes.Unauthenticated, status.Code(err))
	})
}
