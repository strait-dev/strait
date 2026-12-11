//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// What belongs to the whole project is closed to a key bound to one
// environment, and what it may count is its environment's.
func TestBoundKeysAndProjectLevelData(t *testing.T) {
	ctx := context.Background()
	p := newBoundProject(t, "project-level")

	// answer is the status and error message of a request.
	answer := func(t *testing.T, method, path, key, body string) (int, string) {
		t.Helper()
		rec := p.bearer(method, path, key, body)
		var got struct {
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if rec.Body.Len() > 0 && rec.Code >= http.StatusBadRequest {
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got), rec.Body.String())
		}
		return rec.Code, got.Error.Message
	}

	t.Run("EVT-286 a bound key is refused a log drain list and read like a write", func(t *testing.T) {
		drain := p.send(t, http.MethodPost, "/v1/log-drains", p.project, map[string]any{
			"project_id": p.id, "name": "all", "drain_type": "http", "endpoint_url": "https://example.com/logs", "auth_type": "none",
		}, http.StatusCreated)
		for _, key := range []string{p.aa, p.bb} {
			for _, request := range []struct{ method, path, body string }{
				{http.MethodGet, "/v1/log-drains", ""},
				{http.MethodGet, "/v1/log-drains/" + drain, ""},
				{http.MethodGet, "/v1/log-drains/" + testutil.ID("no-such-drain"), ""},
				{http.MethodPatch, "/v1/log-drains/" + drain, `{"name":"mine"}`},
				{http.MethodDelete, "/v1/log-drains/" + drain, ""},
			} {
				status, message := answer(t, request.method, request.path, key, request.body)
				assert.Equal(t, http.StatusForbidden, status, "%s %s", request.method, request.path)
				assert.Equal(t, "log drains require a project-wide key", message, "%s %s", request.method, request.path)
			}
		}
		status, _ := answer(t, http.MethodGet, "/v1/log-drains/"+drain, p.project, "")
		assert.Equal(t, http.StatusOK, status)
	})

	t.Run("EVT-287 a bound key cannot change or delete an event source", func(t *testing.T) {
		source := p.send(t, http.MethodPost, "/v1/event-sources", p.project, map[string]any{"project_id": p.id, "name": "shared"}, http.StatusCreated)
		for _, key := range []string{p.aa, p.bb} {
			for _, request := range []struct{ method, body string }{{http.MethodPatch, `{"enabled":false}`}, {http.MethodDelete, ""}} {
				status, message := answer(t, request.method, "/v1/event-sources/"+source, key, request.body)
				assert.Equal(t, http.StatusForbidden, status, request.method)
				assert.Equal(t, "event sources requires a project-wide key", message, request.method)
			}
			status, _ := answer(t, http.MethodGet, "/v1/event-sources/"+source, key, "")
			assert.Equal(t, http.StatusOK, status, "reads are unchanged")
		}
		assert.Equal(t, 1, p.count(t, `SELECT count(*) FROM event_sources WHERE id = $1 AND enabled`, source))

		status, message := answer(t, http.MethodPatch, "/v1/event-sources/"+source, p.project, `{"enabled":false}`)
		assert.Equal(t, http.StatusNoContent, status, message)
		status, message = answer(t, http.MethodDelete, "/v1/event-sources/"+source, p.project, "")
		assert.Equal(t, http.StatusNoContent, status, message)
	})

	t.Run("ACC-168 stats count only the runs of a bound key's environment", func(t *testing.T) {
		runs := func(environmentID string, states ...domain.RunStateName) {
			slug := testutil.ID("stats-" + environmentID)
			jobID := p.send(t, http.MethodPost, "/v1/jobs", p.project, map[string]any{
				"project_id": p.id, "environment_id": environmentID, "name": slug, "slug": slug, "endpoint_url": "https://example.com/run",
			}, http.StatusCreated)
			for _, state := range states {
				run := testutil.BuildRun(&domain.Job{ID: jobID, ProjectID: p.id}, &testutil.RunOpts{Status: &state})
				run.JobVersion = 1
				require.NoError(t, p.admin.CreateRun(ctx, run))
			}
		}
		runs(p.aaID, domain.RunStateQueued, domain.RunStateRunning)
		runs(p.bbID, domain.RunStateQueued, domain.RunStateQueued, domain.RunStateRunning, domain.RunStateRunning, domain.RunStateRunning)

		stats := func(key string) map[string]int {
			rec := p.bearer(http.MethodGet, "/v1/stats", key, "")
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			var got map[string]int
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
			return got
		}
		assert.Equal(t, map[string]int{"queued": 1, "running": 1, "scheduled": 0}, stats(p.aa))
		assert.Equal(t, map[string]int{"queued": 2, "running": 3, "scheduled": 0}, stats(p.bb))
		assert.Equal(t, map[string]int{"queued": 3, "running": 4, "scheduled": 0}, stats(p.project))
	})
}
