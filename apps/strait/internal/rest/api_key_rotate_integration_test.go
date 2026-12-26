//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newRotatableKey creates a key over HTTP that expires in a day.
func newRotatableKey(t *testing.T, api appRoleAPI, projectID string) CreateAPIKeyResponse {
	t.Helper()
	rec := api.internal(http.MethodPost, "/v2/api-keys", projectID,
		`{"project_id":"`+projectID+`","name":"old","expires_in_days":1,"scopes":["jobs:read"]}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var key CreateAPIKeyResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &key))
	return key
}

// rotatedKeyWorks rotates a key and uses the one it gets.
func rotatedKeyWorks(t *testing.T, api appRoleAPI, projectID, keyID string) {
	t.Helper()
	rec := api.internal(http.MethodPost, "/v2/api-keys/"+keyID+"/rotate", projectID, `{}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var rotated struct {
		Key string `json:"key"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &rotated))
	used := api.bearer(http.MethodGet, "/v2/jobs", rotated.Key, "")
	assert.Equal(t, http.StatusOK, used.Code, "the replacement works: %s", used.Body.String())
}

// A replacement keeps the expiry of the old key, so a key that has expired is refused and no
// replacement is stored. A key that has not expired is rotated.
func TestRotatingAnExpiredKey_ACC048(t *testing.T) {
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "rotate-expired")
	expired, live := newRotatableKey(t, api, projectID), newRotatableKey(t, api, projectID)
	_, err := api.db.Pool.Exec(context.Background(),
		`UPDATE api_keys SET expires_at = now() - interval '1 hour' WHERE id = $1`, expired.ID)
	require.NoError(t, err)

	rec := api.internal(http.MethodPost, "/v2/api-keys/"+expired.ID+"/rotate", projectID, `{}`)
	assert.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), "api key has expired")
	assert.Equal(t, 2, api.count(t, `SELECT count(*) FROM api_keys WHERE project_id = $1`, projectID), "no replacement is stored")

	rotatedKeyWorks(t, api, projectID, live.ID)
}

// A rotation whose notice to the worker streams fails answers 503 and changes nothing: the caller
// never gets the new key, so it must not exist, and the old one is free to be rotated again.
func TestRotationIsUndoneWhenItsNoticeFails_ACC226(t *testing.T) {
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "rotate-rollback")
	key := newRotatableKey(t, api, projectID)
	publisher := &mockPublisher{publishFn: func(context.Context, string, []byte) error { return errors.New("redis down") }}
	api.srv.config.GRPCEnabled = true
	api.srv.pubsub = publisher

	rec := api.internal(http.MethodPost, "/v2/api-keys/"+key.ID+"/rotate", projectID, `{}`)
	require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())

	assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM api_keys WHERE project_id = $1`, projectID), "the replacement is undone")
	assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM api_keys
		WHERE id = $1 AND replaced_by_key_id IS NULL AND grace_expires_at IS NULL AND revoked_at IS NULL`, key.ID), "the old key is as it was")
	used := api.bearer(http.MethodGet, "/v2/jobs", key.Key, "")
	assert.Equal(t, http.StatusOK, used.Code, "the old key still works: %s", used.Body.String())

	publisher.publishFn = nil
	rotatedKeyWorks(t, api, projectID, key.ID)
}
