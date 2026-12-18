//go:build integration

package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// REST-535: the payload schema of a job is checked when the job is triggered. A run that spawns a child, or continues
// as a new run, gives it a payload the schema does not check.
func TestREST535_ARunStartsAnotherWithAPayloadTheSchemaDoesNotCheck(t *testing.T) {
	f := newSpawnFixture(t, "")
	_, err := f.db.Pool.Exec(t.Context(), `UPDATE jobs SET payload_schema = '{"type":"object","required":["id"]}' WHERE id = $1`, f.job.ID)
	require.NoError(t, err)
	trigger := authedProjectRequest(http.MethodPost, "/v1/jobs/"+f.job.ID+"/trigger", `{"payload":{}}`, f.job.ProjectID)
	require.Equal(t, http.StatusBadRequest, f.serve(trigger).Code, "a trigger is checked")

	parent := f.newParent(t)
	spawned := f.call(t, parent.ID, "spawn", `{"job_slug":"`+f.job.Slug+`","project_id":"`+f.job.ProjectID+`","payload":{}}`)
	assert.Equal(t, http.StatusCreated, spawned.Code, spawned.Body.String())
	continued := f.call(t, parent.ID, "continue", `{"payload":{}}`)
	assert.Equal(t, http.StatusCreated, continued.Code, continued.Body.String())
}

// serve answers one request.
func (f *spawnFixture) serve(req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	f.srv.ServeHTTP(rec, req)
	return rec
}
