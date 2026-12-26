//go:build integration

package rest

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// ACC-248: the old key keeps working through its rotation: while the rotation runs, and when it does not commit.
func TestACC248_AKeyWorksThroughItsRotation(t *testing.T) {
	prepare := func(t *testing.T, api appRoleAPI, name string) (key *domain.APIKey, raw string, rotate func() int) {
		t.Helper()
		withSharedKeyCache(t, api)
		projectID := newAppProject(t, api, name)
		key, raw = newProjectKey(t, api, projectID, name, "", domain.PermissionJobsRead)
		require.Equal(t, http.StatusOK, api.bearer(http.MethodGet, keyProbePath, raw, "").Code)
		return key, raw, func() int {
			return api.internal(http.MethodPost, "/v2/api-keys/"+key.ID+"/rotate", projectID, `{"grace_period_secs":3600}`).Code
		}
	}

	t.Run("ACC-248 the old key answers while the rotation runs", func(t *testing.T) {
		api := newAppRoleAPI(t)
		key, raw, rotate := prepare(t, api, "rotation-runs")
		var during []int
		api.srv.pubsub = &mockPublisher{publishFn: func(_ context.Context, channel string, _ []byte) error {
			if channel == apiKeyExpiresChannel(key.ID) {
				during = append(during, api.bearer(http.MethodGet, keyProbePath, raw, "").Code)
			}
			return nil
		}}
		require.Equal(t, http.StatusCreated, rotate())
		assert.Equal(t, []int{http.StatusOK}, during)
	})

	t.Run("ACC-248 the old key answers after a rotation that did not commit", func(t *testing.T) {
		api := newAppRoleAPI(t)
		key, raw, rotate := prepare(t, api, "rotation-fails")
		pool := api.srv.txPool
		api.srv.txPool = idemTxPool{TxBeginner: pool, failCommit: true}
		require.GreaterOrEqual(t, rotate(), http.StatusInternalServerError)
		api.srv.txPool = pool
		require.Equal(t, 1, api.count(t,
			`SELECT count(*) FROM api_keys WHERE id = $1 AND replaced_by_key_id IS NULL AND revoked_at IS NULL`, key.ID))

		rec := api.bearer(http.MethodGet, keyProbePath, raw, "")
		assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	})
}
