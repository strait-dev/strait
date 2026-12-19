//go:build integration

package api

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// REST-543: a purge of event triggers that stops at its limit says so.
func TestREST543_APurgeThatStopsAtItsLimitSaysSo(t *testing.T) {
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "purge-limit")
	_, err := api.db.Pool.Exec(t.Context(), `
		INSERT INTO run_waits (id, event_key, project_id, source_type, status, timeout_secs, requested_at, received_at, expires_at)
		SELECT uuidv7()::text, 'old-' || n, $1, 'job_run', 'canceled', 300, now() - interval '60 days', now() - interval '60 days', now() - interval '60 days'
		FROM generate_series(1, $2::int) n`, projectID, overBulkLimit)
	require.NoError(t, err)

	rec := api.internal(http.MethodPost, "/v1/events/purge", projectID, `{"older_than_days":30}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	left := api.count(t, `SELECT count(*) FROM run_waits WHERE project_id = $1`, projectID)
	require.Equal(t, 1, left)
	assert.True(t, hasMore(t, rec))

	rec = api.internal(http.MethodPost, "/v1/events/purge", projectID, `{"older_than_days":30}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.False(t, hasMore(t, rec), "the second call finished the work")
}
