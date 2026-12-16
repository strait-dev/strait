package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

func TestOIDCAuthChecksProjectAccessWithProjectScope(t *testing.T) {
	t.Parallel()
	key, pubPEM := mustOIDCKeyPair(t)
	signed := mustSignOIDCToken(t, key, jwt.RegisteredClaims{
		Subject:   "user-valid",
		Issuer:    "https://issuer.test",
		Audience:  []string{"aud-test"},
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
	})

	ms := &APIStoreMock{}
	var accessProject string
	var accessScoped bool
	ms.UserHasProjectAccessFunc = func(ctx context.Context, _, _ string) (bool, error) {
		accessProject, accessScoped = store.ScopedProject(ctx)
		return true, nil
	}
	ms.QueueStatsFunc = func(context.Context) (*store.QueueStats, error) { return &store.QueueStats{}, nil }
	ms.GetUserPermissionsFunc = func(context.Context, string, string) ([]string, error) {
		return []string{domain.ScopeStatsRead}, nil
	}

	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:   "test-secret-value",
			JWTSigningKey:    testJWTSigningKey,
			OIDCEnabled:      true,
			OIDCIssuer:       "https://issuer.test",
			OIDCAudience:     "aud-test",
			OIDCPublicKeyPEM: string(pubPEM),
		},
		Store: ms,
	})
	closeOnCleanup(t, srv)

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/stats", nil)
	r.Header.Set("Authorization", "Bearer "+signed)
	r.Header.Set("X-Project-Id", "22222222-2222-2222-2222-222222222222")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.True(t, accessScoped)
	assert.Equal(t, "22222222-2222-2222-2222-222222222222", accessProject)
}

func TestOIDCMachineAuthScopesMappingLookup(t *testing.T) {
	t.Parallel()
	key, pubPEM := mustOIDCKeyPair(t)
	signed := mustSignOIDCToken(t, key, jwt.RegisteredClaims{
		Subject:   "deploy-bot",
		Issuer:    "https://issuer.test",
		Audience:  []string{"aud-test"},
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
	})

	const projectID = "22222222-2222-2222-2222-222222222222"
	ms := &APIStoreMock{}
	ms.UserHasProjectAccessFunc = func(context.Context, string, string) (bool, error) { return false, nil }
	var mappingProject string
	var mappingScoped bool
	ms.ListOIDCClaimMappingsFunc = func(ctx context.Context, _ store.ProjectScope) ([]domain.OIDCClaimMapping, error) {
		mappingProject, mappingScoped = store.ScopedProject(ctx)
		return nil, nil
	}

	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:   "test-secret-value",
			JWTSigningKey:    testJWTSigningKey,
			OIDCEnabled:      true,
			OIDCIssuer:       "https://issuer.test",
			OIDCAudience:     "aud-test",
			OIDCPublicKeyPEM: string(pubPEM),
		},
		Store: ms,
	})
	closeOnCleanup(t, srv)

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/stats", nil)
	r.Header.Set("Authorization", "Bearer "+signed)
	r.Header.Set("X-Project-Id", projectID)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, r)
	require.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
	assert.True(t, mappingScoped)
	assert.Equal(t, projectID, mappingProject)
}

func TestStripeReplayTTLCoversFutureTimestampTolerance(t *testing.T) {
	t.Parallel()
	assert.GreaterOrEqual(t, eventSourceReplayTTL("stripe-v1"), 2*5*time.Minute)
	assert.Equal(t, eventDispatchDedupeWindow, eventSourceReplayTTL("hmac-sha256"))
	assert.Equal(t, eventDispatchDedupeWindow, eventSourceReplayTTL("github-sha256"))
}
