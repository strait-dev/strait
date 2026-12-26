//go:build integration

package rest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// overBulkLimit is one row more than one call of a bulk route takes.
const overBulkLimit = 10_001

// hasMore is what the answer of a bulk route says about work that is left.
func hasMore(t *testing.T, rec *httptest.ResponseRecorder) bool {
	t.Helper()
	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	more, ok := body[fieldHasMore].(bool)
	require.True(t, ok, rec.Body.String())
	return more
}

// REST-531: a bulk cancel by filter that stops at its limit says so.
func TestREST531_ABulkCancelThatStopsAtItsLimitSaysSo(t *testing.T) {
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "bulk-limit")
	job := testutil.MustCreateJob(t, t.Context(), api.admin, &testutil.JobOpts{ProjectID: &projectID})
	_, err := api.db.Pool.Exec(t.Context(), `
		INSERT INTO runs (project_id, definition_id, queued_at)
		SELECT $1, $2, now() FROM generate_series(1, $3::int)`, projectID, job.ID, overBulkLimit)
	require.NoError(t, err)

	rec := api.internal(http.MethodPost, "/v2/runs/bulk-cancel", projectID, `{"filter":{"job_id":"`+job.ID+`"}}`)
	require.Equal(t, http.StatusOK, rec.Code)
	left := api.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1 AND state = 'queued'`, job.ID)
	require.Equal(t, 1, left)
	assert.True(t, hasMore(t, rec))

	rec = api.internal(http.MethodPost, "/v2/runs/bulk-cancel", projectID, `{"filter":{"job_id":"`+job.ID+`"}}`)
	require.Equal(t, http.StatusOK, rec.Code)
	assert.False(t, hasMore(t, rec), "the second call finished the work")
	assert.Zero(t, api.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1 AND state = 'queued'`, job.ID))
}
