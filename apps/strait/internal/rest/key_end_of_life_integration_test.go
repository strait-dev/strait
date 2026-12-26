//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/pubsub"
	"strait/internal/testutil"
)

const keyProbePath = "/v2/jobs"

func newProjectKey(t *testing.T, api appRoleAPI, projectID, name, orgID string, scopes ...string) (key *domain.APIKey, raw string) {
	t.Helper()
	raw = "strait_" + strings.Repeat("0", 24) + name
	expires := time.Now().Add(24 * time.Hour)
	key = &domain.APIKey{
		ExpiresAt: &expires,
		ProjectID: projectID, OrgID: orgID, Name: name,
		KeyHash: hashAPIKey(raw), KeyPrefix: raw[:domain.APIKeyPrefixLen], Scopes: scopes,
	}
	require.NoError(t, api.admin.CreateAPIKey(t.Context(), key))
	return key, raw
}

// withSharedKeyCache gives the server the API key cache of a deployment: entries live in Redis.
func withSharedKeyCache(t *testing.T, api appRoleAPI) {
	t.Helper()
	deps, stop := newTestRedisCacheDeps(t, nil)
	t.Cleanup(stop)
	cache := newAPIKeyCache(time.Minute, deps)
	t.Cleanup(cache.Stop)
	api.srv.apiKeyCache = cache
}

// A request that reads the key after the cache was cleared and before the change commits still sees the old row. What it
// read must not serve anyone once the change is answered.
func TestAKeyReadDuringItsRevokeOrRotationIsNotKept(t *testing.T) {
	t.Run("ACC-243 a key read while it is revoked is refused afterwards", func(t *testing.T) {
		api := newAppRoleAPI(t)
		withSharedKeyCache(t, api)
		projectID := newAppProject(t, api, "revoke-read")
		key, raw := newProjectKey(t, api, projectID, "revoke-read", "", domain.PermissionJobsRead)
		require.Equal(t, http.StatusOK, api.bearer(http.MethodGet, keyProbePath, raw, "").Code)
		var during []int
		api.srv.pubsub = &mockPublisher{publishFn: func(_ context.Context, channel string, _ []byte) error {
			if channel == apiKeyRevokedChannel(key.ID) {
				during = append(during, api.bearer(http.MethodGet, keyProbePath, raw, "").Code)
			}
			return nil
		}}

		rec := api.internal(http.MethodDelete, "/v2/api-keys/"+key.ID, projectID, "")
		require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())

		require.Len(t, during, 1)
		require.NotEqual(t, http.StatusUnauthorized, during[0], "the read fell before the commit")
		assert.Equal(t, http.StatusUnauthorized, api.bearer(http.MethodGet, keyProbePath, raw, "").Code)
	})

	t.Run("ACC-244 a key read while it is rotated ends with its grace period", func(t *testing.T) {
		api := newAppRoleAPI(t)
		withSharedKeyCache(t, api)
		projectID := newAppProject(t, api, "rotate-read")
		key, raw := newProjectKey(t, api, projectID, "rotate-read", "", domain.PermissionJobsRead)
		require.Equal(t, http.StatusOK, api.bearer(http.MethodGet, keyProbePath, raw, "").Code)
		var during []int
		api.srv.pubsub = &mockPublisher{publishFn: func(_ context.Context, channel string, _ []byte) error {
			if channel == apiKeyExpiresChannel(key.ID) {
				during = append(during, api.bearer(http.MethodGet, keyProbePath, raw, "").Code)
			}
			return nil
		}}

		rec := api.internal(http.MethodPost, "/v2/api-keys/"+key.ID+"/rotate", projectID, `{"grace_period_secs":60}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		require.Len(t, during, 1)
		require.NotEqual(t, http.StatusUnauthorized, during[0], "the read fell before the commit")
		assert.Equal(t, http.StatusOK, api.bearer(http.MethodGet, keyProbePath, raw, "").Code, "within the grace period")

		after := time.Now().Add(2 * time.Minute)
		api.srv.authClock = func() time.Time { return after }
		assert.Equal(t, http.StatusUnauthorized, api.bearer(http.MethodGet, keyProbePath, raw, "").Code)
	})
}

// ACC-245: an organization key belongs to the project it was made in, so a key of that project that manages API keys
// revokes it. A key of another project of the organization does not find it.
func TestACC245_AProjectKeyRevokesAnOrganizationKeyOfItsProjectOnly(t *testing.T) {
	api := newAppRoleAPI(t)
	home, sibling := testutil.ID("org-key-home"), testutil.ID("org-key-sibling")
	for _, id := range []string{home, sibling} {
		require.NoError(t, api.admin.CreateProject(t.Context(), &domain.Project{ID: id, OrgID: "org-key", Name: id}))
	}
	orgKey, orgRaw := newProjectKey(t, api, home, "organization", "org-key", domain.PermissionJobsRead)
	_, siblingRaw := newProjectKey(t, api, sibling, "sibling", "", domain.PermissionAPIKeysManage)
	_, homeRaw := newProjectKey(t, api, home, "home", "", domain.PermissionAPIKeysManage)

	assert.Equal(t, http.StatusNotFound, api.bearer(http.MethodDelete, "/v2/api-keys/"+orgKey.ID, siblingRaw, "").Code)
	require.Equal(t, http.StatusOK, api.bearer(http.MethodGet, keyProbePath, orgRaw, "").Code, "still live")

	rec := api.bearer(http.MethodDelete, "/v2/api-keys/"+orgKey.ID, homeRaw, "")
	assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	assert.Equal(t, http.StatusUnauthorized, api.bearer(http.MethodGet, keyProbePath, orgRaw, "").Code)
}

// ACC-246: a revoked key gets no stream token. One it got before opens a stream for the rest of its five minutes.
func TestACC246_AStreamTokenOutlivesItsKeyByItsOwnLifetimeOnly(t *testing.T) {
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "stream-token")
	key, raw := newProjectKey(t, api, projectID, "stream-token", "",
		domain.PermissionRunsRead, domain.PermissionPipelinesRead, domain.PermissionJobsRead)
	// A stream that cannot subscribe ends at once, which is enough to see that it was admitted.
	api.srv.pubsub = &mockPublisher{subscribeFn: func(context.Context, string) (*pubsub.Subscription, error) {
		return nil, errors.New("no feed")
	}}
	open := func(token string) int {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/activity/stream?token="+token, nil)
		rec := httptest.NewRecorder()
		publicidtest.Customer(api.srv).ServeHTTP(rec, req)
		return rec.Code
	}
	asked := time.Now()
	rec := api.bearer(http.MethodPost, "/v2/stream-tokens", raw, "")
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var issued struct {
		Token     string    `json:"token"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &issued))
	require.Equal(t, http.StatusOK, open(issued.Token))

	require.Equal(t, http.StatusNoContent, api.internal(http.MethodDelete, "/v2/api-keys/"+key.ID, projectID, "").Code)

	assert.Equal(t, http.StatusUnauthorized, api.bearer(http.MethodPost, "/v2/stream-tokens", raw, "").Code)
	assert.Equal(t, http.StatusOK, open(issued.Token), "the token is not tied to its key")
	claims := api.srv.parseSSEToken(issued.Token)
	require.NotNil(t, claims)
	assert.WithinDuration(t, asked.Add(5*time.Minute), claims.ExpiresAt.Time, 5*time.Second)
	assert.Equal(t, http.StatusUnauthorized, open(issued.Token+"x"))
}

// ACC-247: a key is checked when a request starts. One that expires while the request runs does not undo it, and the
// next request is refused.
func TestACC247_AKeyThatExpiresDuringARequest(t *testing.T) {
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "expires-during")
	target, _ := newProjectKey(t, api, projectID, "target", "", domain.PermissionJobsRead)
	now := time.Now()
	api.srv.authClock = func() time.Time { return now }
	expires := now.Add(time.Minute)
	raw := "strait_" + strings.Repeat("0", 24) + "expiring"
	require.NoError(t, api.admin.CreateAPIKey(t.Context(), &domain.APIKey{
		ProjectID: projectID, Name: "expiring", KeyHash: hashAPIKey(raw), KeyPrefix: raw[:domain.APIKeyPrefixLen],
		Scopes: []string{domain.PermissionAPIKeysManage, domain.PermissionJobsRead}, ExpiresAt: &expires,
	}))
	api.srv.pubsub = &mockPublisher{publishFn: func(context.Context, string, []byte) error {
		now = expires.Add(time.Second)
		return nil
	}}

	rec := api.bearer(http.MethodDelete, "/v2/api-keys/"+target.ID, raw, "")
	require.True(t, now.After(expires), "the key expired while the request ran")
	assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM api_keys WHERE id = $1 AND revoked_at IS NOT NULL`, target.ID))
	assert.Equal(t, http.StatusUnauthorized, api.bearer(http.MethodGet, keyProbePath, raw, "").Code)
}
