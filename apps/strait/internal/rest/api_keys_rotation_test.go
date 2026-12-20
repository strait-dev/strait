package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

// TestRevokeAPIKey_RateLimited is the regression guard for the missing rate
// limit on the API-key revoke endpoint: like create and rotate, DELETE must be
// throttled so a single key holder cannot fire unbounded revocations.
func TestRevokeAPIKey_RateLimited(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetAPIKeyByIDFunc: func(_ context.Context, _ store.ProjectScope, id string) (*domain.APIKey, error) {
			return &domain.APIKey{ProjectID: "proj-1", ID: id, KeyHash: "h"}, nil
		},
		RevokeAPIKeyFunc: func(_ context.Context, _ store.ProjectScope, _ string) error { return nil },
	}
	cfg := &config.Config{
		InternalSecret:      "test-secret-value",
		MaxBulkTriggerItems: 500,
		JWTSigningKey:       testJWTSigningKey,
		RateLimitRequests:   10000, // global cap high; the per-route revoke cap is 10/min
		RateLimitWindow:     time.Minute,
	}
	srv := NewServer(ServerDeps{Config: cfg, Store: ms, Queue: &mockQueue{}})
	closeOnCleanup(t, srv)

	var got429 bool
	for range 15 {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodDelete, "/v2/api-keys/key-1", "", "proj-1"))
		if w.Code == http.StatusTooManyRequests {
			got429 = true
			break
		}
	}
	require.True(t, got429, "DELETE /v2/api-keys/{api_key_id} must be rate limited")
}

func TestHandleRotateAPIKey_ACC039(t *testing.T) {
	t.Parallel()

	expiresAt := time.Now().Add(24 * time.Hour)
	ms := &APIStoreMock{GetOrgMembershipFunc: orgOneMembershipStub}
	ms.GetAPIKeyByIDFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.APIKey, error) {
		return &domain.APIKey{ID: id, ProjectID: "proj-1", OrgID: "org-1", Name: "prod key", Scopes: []string{"jobs:read"}, ExpiresAt: &expiresAt}, nil
	}
	ms.CreateAPIKeyFunc = func(_ context.Context, key *domain.APIKey) error {
		require.Equal(t, "proj-1",
			key.ProjectID,
		)
		require.Equal(t, "org-1",
			key.OrgID,
		)

		key.ID = "key-2"
		return nil
	}
	ms.MarkAPIKeyRotatedFunc = func(_ context.Context, oldKeyID, newKeyID string, _ time.Time) error {
		require.False(t, oldKeyID !=
			"key-1" ||
			newKeyID == "")

		return nil
	}

	srv := newTestServer(t, ms, nil, nil)
	req := authedProjectRequest(http.MethodPost, "/v2/api-keys/key-1/rotate", `{"grace_period_secs":1800}`, "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusCreated,

		w.Code)
	require.Contains(
		t, w.
			Body.String(), "grace_expires_at")
}

func TestHandleRotateAPIKey_PublishesWorkerExpiryDeadline(t *testing.T) {
	t.Parallel()

	expiresAt := time.Now().Add(24 * time.Hour)
	ms := &APIStoreMock{GetOrgMembershipFunc: orgOneMembershipStub}
	ms.GetAPIKeyByIDFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.APIKey, error) {
		return &domain.APIKey{ID: id, ProjectID: "proj-1", OrgID: "org-1", Name: "worker key", Scopes: []string{domain.PermissionWorkersConnect}, ExpiresAt: &expiresAt}, nil
	}
	ms.CreateAPIKeyFunc = func(_ context.Context, key *domain.APIKey) error {
		key.ID = "key-new"
		return nil
	}
	ms.MarkAPIKeyRotatedFunc = func(_ context.Context, oldKeyID, newKeyID string, graceExpiresAt time.Time) error {
		require.False(t, oldKeyID !=
			"key-old" ||
			newKeyID != "key-new",
		)
		require.Positive(t, time.Until(graceExpiresAt))

		return nil
	}

	var publishedChannel string
	var publishedDeadline time.Time
	pub := &mockPublisher{publishFn: func(_ context.Context, channel string, data []byte) error {
		publishedChannel = channel
		var err error
		publishedDeadline, err = time.Parse(time.RFC3339Nano, string(data))
		require.NoError(t, err)

		return nil
	}}
	srv := newTestServer(t, ms, nil, pub)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxInternalCallerKey, true)

	_, err := srv.handleRotateAPIKey(ctx, &RotateAPIKeyInput{
		KeyID: "key-old",
		Body:  RotateAPIKeyRequest{GracePeriodSecs: 30 * 60},
	})
	require.NoError(t, err)
	require.Equal(t, "apikey:expires:key-old",

		publishedChannel,
	)
	require.Positive(t, time.Until(publishedDeadline))
}

func TestHandleRotateAPIKey_GRPCEnabledRequiresPubSubBeforeRotating(t *testing.T) {
	t.Parallel()

	expiresAt := time.Now().Add(24 * time.Hour)
	created := false
	rotated := false
	ms := &APIStoreMock{GetOrgMembershipFunc: orgOneMembershipStub}
	ms.GetAPIKeyByIDFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.APIKey, error) {
		return &domain.APIKey{ID: id, ProjectID: "proj-1", OrgID: "org-1", Name: "worker key", Scopes: []string{domain.PermissionWorkersConnect}, ExpiresAt: &expiresAt}, nil
	}
	ms.CreateAPIKeyFunc = func(_ context.Context, _ *domain.APIKey) error {
		created = true
		return nil
	}
	ms.MarkAPIKeyRotatedFunc = func(context.Context, string, string, time.Time) error {
		rotated = true
		return nil
	}

	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:      "test-secret-value",
			MaxBulkTriggerItems: 500,
			JWTSigningKey:       testJWTSigningKey,
			GRPCEnabled:         true,
		},
		Store: ms,
		Queue: &mockQueue{},
	})
	closeOnCleanup(t, srv)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/api-keys/key-old/rotate", `{"grace_period_secs":1800}`, "proj-1"))
	require.Equal(t, http.StatusServiceUnavailable,

		w.Code)
	require.False(t, created)
	require.False(t, rotated)
}

// TestHandleRotateAPIKey_NoGhostKeyWhenMarkFails_ACC047 is the regression guard for the
// rotation ghost-row bug: rotation now goes through the atomic CreateRotatedAPIKeyScoped
// transaction, so when marking the old key rotated fails the new key is rolled
// back. The handler must return 500 without any compensating RevokeAPIKey call
// (which previously could itself fail and leave an orphaned active key).
func TestHandleRotateAPIKey_NoGhostKeyWhenMarkFails_ACC047(t *testing.T) {
	t.Parallel()

	expiresAt := time.Now().Add(24 * time.Hour)
	var revokeCalled atomic.Bool
	ms := &APIStoreMock{GetOrgMembershipFunc: orgOneMembershipStub}
	ms.GetAPIKeyByIDFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.APIKey, error) {
		return &domain.APIKey{ID: id, ProjectID: "proj-1", OrgID: "org-1", Name: "prod key", Scopes: []string{"jobs:read"}, ExpiresAt: &expiresAt}, nil
	}
	ms.CreateAPIKeyFunc = func(_ context.Context, key *domain.APIKey) error {
		key.ID = "key-replacement"
		return nil
	}
	ms.MarkAPIKeyRotatedFunc = func(_ context.Context, oldKeyID, newKeyID string, _ time.Time) error {
		require.False(t, oldKeyID !=
			"key-1" ||
			newKeyID != "key-replacement",
		)

		return errors.New("lost rotation race")
	}
	ms.RevokeAPIKeyFunc = func(_ context.Context, _ store.ProjectScope, _ string) error {
		revokeCalled.Store(true)
		return nil
	}

	srv := newTestServer(t, ms, nil, nil)
	req := authedProjectRequest(http.MethodPost, "/v2/api-keys/key-1/rotate", `{"grace_period_secs":1800}`, "proj-1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusInternalServerError, w.Code)
	require.False(t, revokeCalled.Load(),
		"atomic rotation rolls back; no compensating revoke should run")
}

func TestAPIKeyAuth_RejectsExpiredRotationGrace_ACC041(t *testing.T) {
	t.Parallel()

	past := time.Now().Add(-time.Minute)
	ms := &APIStoreMock{}
	ms.GetAPIKeyByHashFunc = func(_ context.Context, _ string) (*domain.APIKey, error) {
		return &domain.APIKey{ID: "k1", ProjectID: "proj-1", Scopes: []string{"stats:read"}, GraceExpiresAt: &past}, nil
	}
	srv := newTestServer(t, ms, nil, nil)

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/stats", nil)
	r.Header.Set("Authorization", "Bearer strait_test")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, r)
	require.Equal(t, http.StatusUnauthorized,

		w.Code)
}
