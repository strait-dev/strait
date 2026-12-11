//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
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

	t.Run("EVT-288 a bound key cannot create an event source", func(t *testing.T) {
		for _, key := range []string{p.aa, p.bb} {
			status, message := answer(t, http.MethodPost, "/v1/event-sources", key, `{"project_id":"`+p.id+`","name":"mine"}`)
			assert.Equal(t, http.StatusForbidden, status)
			assert.Equal(t, "event sources requires a project-wide key", message)
		}
		assert.Zero(t, p.count(t, `SELECT count(*) FROM event_sources WHERE project_id = $1 AND name = 'mine'`, p.id))
	})

	source := p.send(t, http.MethodPost, "/v1/event-sources", p.project, map[string]any{"project_id": p.id, "name": "subscribed"}, http.StatusCreated)
	job := func(slug, environmentID string) string {
		body := map[string]any{"project_id": p.id, "name": slug, "slug": slug, "endpoint_url": "https://example.com/run"}
		if environmentID != "" {
			body["environment_id"] = environmentID
		}
		return p.send(t, http.MethodPost, "/v1/jobs", p.project, body, http.StatusCreated)
	}
	subscribe := func(key, targetType, targetID string) string {
		return p.send(t, http.MethodPost, "/v1/event-sources/"+source+"/subscribe", key,
			map[string]any{"target_type": targetType, "target_id": targetID}, http.StatusCreated)
	}
	listed := func(t *testing.T, key string) []string {
		t.Helper()
		rec := p.bearer(http.MethodGet, "/v1/event-sources/"+source+"/subscriptions", key, "")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var subs []domain.EventSubscription
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &subs))
		ids := make([]string, 0, len(subs))
		for _, sub := range subs {
			ids = append(ids, sub.ID)
		}
		return ids
	}
	remove := func(t *testing.T, key, id string) int {
		t.Helper()
		status, _ := answer(t, http.MethodDelete, "/v1/event-sources/"+source+"/subscriptions/"+id, key, "")
		return status
	}
	exists := func(t *testing.T, id string) bool {
		t.Helper()
		return p.count(t, `SELECT count(*) FROM event_subscriptions WHERE id = $1`, id) == 1
	}

	aaJob := job("sub-aa", p.aaID)
	aaSub := subscribe(p.aa, "job", aaJob)
	bbSub := subscribe(p.bb, "job", job("sub-bb", p.bbID))
	sharedSub := subscribe(p.project, "job", job("sub-project", ""))

	t.Run("EVT-289 a bound key lists and deletes no other environment's subscription", func(t *testing.T) {
		assert.ElementsMatch(t, []string{aaSub, sharedSub}, listed(t, p.aa))
		assert.ElementsMatch(t, []string{bbSub, sharedSub}, listed(t, p.bb))
		assert.ElementsMatch(t, []string{aaSub, bbSub, sharedSub}, listed(t, p.project))

		assert.Equal(t, http.StatusNotFound, remove(t, p.aa, bbSub))
		assert.Equal(t, http.StatusNotFound, remove(t, p.bb, aaSub))
		assert.True(t, exists(t, aaSub))
		assert.True(t, exists(t, bbSub))
	})

	t.Run("EVT-290 a project-level subscription is read-only to a bound key", func(t *testing.T) {
		for _, key := range []string{p.aa, p.bb} {
			status, message := answer(t, http.MethodDelete, "/v1/event-sources/"+source+"/subscriptions/"+sharedSub, key, "")
			assert.Equal(t, http.StatusForbidden, status)
			assert.Equal(t, "a project-level event subscription requires a project-wide key", message)
		}
		assert.True(t, exists(t, sharedSub))
		assert.Equal(t, http.StatusNoContent, remove(t, p.project, sharedSub))
		assert.False(t, exists(t, sharedSub))
	})

	t.Run("EVT-291 a bound key's subscription follows the environment of its target", func(t *testing.T) {
		pipeline := p.send(t, http.MethodPost, "/v1/workflows", p.project, map[string]any{
			"project_id": p.id, "name": "unpinned", "slug": "unpinned",
			"steps": []map[string]any{{"job_id": aaJob, "step_ref": "only"}},
		}, http.StatusCreated)
		// The pipeline runs only aa's job, so aa both subscribes and removes it.
		assert.Equal(t, http.StatusNoContent, remove(t, p.aa, subscribe(p.aa, "workflow", pipeline)))

		p.moveJob(t, aaJob, p.bbID)
		assert.Empty(t, listed(t, p.aa))
		assert.Equal(t, http.StatusNotFound, remove(t, p.aa, aaSub))
		assert.ElementsMatch(t, []string{aaSub, bbSub}, listed(t, p.bb))
		assert.Equal(t, http.StatusNoContent, remove(t, p.bb, aaSub))
		assert.Equal(t, http.StatusNoContent, remove(t, p.aa, subscribe(p.project, "job", job("sub-aa-again", p.aaID))))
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
