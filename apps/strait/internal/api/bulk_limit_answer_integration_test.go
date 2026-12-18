//go:build integration

package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// overBulkLimit is one row more than one call of a bulk route takes.
const overBulkLimit = 10_001

// saysMoreRemain reports whether the answer of a bulk route differs from one that finished the work: a field beside
// the ones in done tells the caller to call again.
func saysMoreRemain(t *testing.T, rec *httptest.ResponseRecorder, done ...string) bool {
	t.Helper()
	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	for _, field := range done {
		require.Contains(t, body, field)
		delete(body, field)
	}
	for _, value := range body {
		if value != nil && !reflect.ValueOf(value).IsZero() {
			return true
		}
	}
	return false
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

	rec := api.internal(http.MethodPost, "/v1/runs/bulk-cancel-all", projectID, `{"job_id":"`+job.ID+`"}`)
	require.Equal(t, http.StatusOK, rec.Code)
	left := api.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1 AND state = 'queued'`, job.ID)
	if left > 0 {
		assert.True(t, saysMoreRemain(t, rec, wordCanceled, fieldRunIDs), "%d runs are left and the answer does not say so", left)
	}
}
