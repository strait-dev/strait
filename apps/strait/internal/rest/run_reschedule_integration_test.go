//go:build integration

package rest

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// REST-561: a reschedule is held to what a trigger is, by the payload schema of the version the run is on. A refused one
// leaves the run as it was.
func TestREST561_ARescheduleIsHeldToTheChecksOfATrigger(t *testing.T) {
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "reschedule-checks")
	in := func(d time.Duration) string { return time.Now().Add(d).UTC().Format(time.RFC3339) }

	rec := api.internal(http.MethodPost, "/v2/jobs", projectID, `{"project_id":"`+projectID+`","name":"order","slug":"order",
		"endpoint_url":"https://example.com/run","payload_schema":{"type":"object","properties":{"order":{"type":"integer"}}}}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var job domain.Job
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &job))
	rec = api.internal(http.MethodPost, "/v2/jobs/"+job.ID+"/trigger", projectID, `{"payload":{"order":1},"scheduled_at":"`+in(time.Hour)+`"}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var run domain.JobRun
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &run))
	// The next version of the job takes text. The run stays on the version that takes a number.
	rec = api.internal(http.MethodPatch, "/v2/jobs/"+job.ID, projectID,
		`{"payload_schema":{"type":"object","properties":{"order":{"type":"string"}}}}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	state := func() string {
		var row string
		require.NoError(t, api.db.Pool.QueryRow(t.Context(),
			`SELECT state || scheduled_at::text || payload::text FROM runs WHERE id = $1`, run.ID).Scan(&row))
		return row
	}
	reschedule := func(body string) (int, string) {
		rec := api.internal(http.MethodPost, "/v2/runs/"+run.ID+"/reschedule", projectID, body)
		return rec.Code, rec.Body.String()
	}
	before := state()
	for _, tt := range []struct{ name, body, says string }{
		{"a payload that breaks the schema of its version", `{"scheduled_at":"` + in(time.Hour) + `","payload":{"order":"two"}}`, "payload validation failed"},
		{"a start more than 30 days away", `{"scheduled_at":"` + in(31*24*time.Hour) + `"}`, "30 days"},
		{"a start in the past", `{"scheduled_at":"` + in(-time.Hour) + `"}`, "past"},
	} {
		t.Run("REST-561 "+tt.name, func(t *testing.T) {
			code, body := reschedule(tt.body)
			assert.Equal(t, http.StatusBadRequest, code, body)
			assert.Contains(t, body, tt.says)
			assert.Equal(t, before, state())
		})
	}

	code, body := reschedule(`{"scheduled_at":"` + in(2*time.Hour) + `","payload":{"order":2}}`)
	require.Equal(t, http.StatusOK, code, body)
	assert.NotEqual(t, before, state())
	assert.Contains(t, state(), `{"order": 2}`)
	code, body = reschedule(`{"scheduled_at":"` + in(3*time.Hour) + `"}`)
	require.Equal(t, http.StatusOK, code, body)
	assert.Contains(t, state(), `{"order": 2}`, "no payload keeps the one it has")
}
