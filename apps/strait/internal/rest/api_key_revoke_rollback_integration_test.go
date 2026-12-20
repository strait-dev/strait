//go:build integration

package rest

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// A revoke whose later step fails answers 503 so that the caller sends it again. A
// 5xx rolls the request transaction back, so the revoke has to be one of the writes
// that stand, and the retry has to finish what the first request left.
func TestRevokeStandsWhenALaterStepFails_ACC058(t *testing.T) {
	ctx := context.Background()
	down := errors.New("redis down")

	tests := []struct {
		name string
		// fail breaks one step after the write and returns its repair.
		fail func(t *testing.T, srv *Server, publisher *mockPublisher) func()
	}{
		{
			name: "ACC-058 the broadcast to the worker streams fails",
			fail: func(_ *testing.T, _ *Server, publisher *mockPublisher) func() {
				publisher.publishFn = func(context.Context, string, []byte) error { return down }
				return func() { publisher.publishFn = nil }
			},
		},
		{
			name: "ACC-057 the cached entry cannot be cleared",
			fail: func(t *testing.T, srv *Server, _ *mockPublisher) func() {
				t.Helper()
				client := redis.NewClient(&redis.Options{
					Addr: "127.0.0.1:1", DialTimeout: 100 * time.Millisecond, MaxRetries: -1,
				})
				healthy, broken := srv.apiKeyCache, newAPIKeyCache(time.Minute, apiCacheDeps{Redis: client})
				t.Cleanup(func() {
					broken.Stop()
					_ = client.Close()
				})
				srv.apiKeyCache = broken
				return func() { srv.apiKeyCache = healthy }
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			api := newAppRoleAPI(t)
			projectID := newAppProject(t, api, "revoke-rollback")
			publisher := &mockPublisher{}
			api.srv.config.GRPCEnabled = true
			api.srv.pubsub = publisher
			const raw = "strait_revoke_rollback_key"
			key := &domain.APIKey{
				ProjectID: projectID, Name: "leaked", KeyHash: hashAPIKey(raw),
				KeyPrefix: raw[:domain.APIKeyPrefixLen], Scopes: []string{domain.PermissionJobsRead},
			}
			require.NoError(t, api.admin.CreateAPIKey(ctx, key))
			repair := tt.fail(t, api.srv, publisher)

			rec := api.internal(http.MethodDelete, "/v2/api-keys/"+key.ID, projectID, "")
			require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())

			var revoked bool
			require.NoError(t, api.db.Pool.QueryRow(ctx,
				`SELECT revoked_at IS NOT NULL FROM api_keys WHERE id = $1`, key.ID).Scan(&revoked))
			assert.True(t, revoked, "the key still works after the revoke")

			repair()
			rec = api.internal(http.MethodDelete, "/v2/api-keys/"+key.ID, projectID, "")
			assert.Equal(t, http.StatusNoContent, rec.Code, "the retry finishes the revoke: %s", rec.Body.String())
		})
	}
}
