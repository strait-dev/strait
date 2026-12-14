//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// A project over its enqueue rate is told so the same way by every route that starts runs: the
// status, the code and the wait do not depend on whether a job or a workflow was asked for.
func TestIntegration_EnqueueThrottledAnswers(t *testing.T) {
	ctx := context.Background()
	h := newFanoutHarness(t)
	projectID, job := h.newProject(t)

	workflow := testutil.MustCreateWorkflow(t, ctx, h.q, &testutil.WorkflowOpts{ProjectID: &projectID})
	step := testutil.BuildWorkflowStep(workflow.ID, &testutil.WorkflowStepOpts{JobID: &job.ID})
	require.NoError(t, h.q.CreateWorkflowStep(ctx, step))
	require.NoError(t, h.q.CreateWorkflowVersionSnapshot(ctx, workflow.ID, workflow.Version))
	ended, err := h.engine.TriggerWorkflow(ctx, workflow.ID, projectID, nil, "test", nil, nil)
	require.NoError(t, err)
	_, err = h.db.Pool.Exec(ctx, `UPDATE workflow_runs SET status = 'failed', finished_at = now() WHERE id = $1`, ended.ID)
	require.NoError(t, err)

	waiting := h.newShape(t, projectID, job, "a job step follows the wait", "throttled", true)
	h.park(t, waiting, "b", 3)

	// Another server spent the bucket, and this one holds no lease of it.
	server := h.withoutLeases(t)
	_, err = h.db.Pool.Exec(ctx, `
		INSERT INTO project_rate_limits (project_id, tokens, max_tokens, refill_per_sec, last_refill_at, updated_at)
		VALUES ($1, 0, 1000, 0, now(), now())
		ON CONFLICT (project_id) DO UPDATE SET tokens = 0, refill_per_sec = 0, last_refill_at = now()`, projectID)
	require.NoError(t, err)

	type answer struct {
		Status     int
		Code       string
		Message    string
		Details    []string
		RetryAfter string
	}
	send := func(t *testing.T, path, body string) answer {
		t.Helper()
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, authedProjectRequest(http.MethodPost, path, body, projectID))
		var decoded struct {
			Error APIError `json:"error"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &decoded), rec.Body.String())
		return answer{
			Status: rec.Code, Code: decoded.Error.Code, Message: decoded.Error.Message,
			Details: decoded.Error.Details, RetryAfter: rec.Header().Get("Retry-After"),
		}
	}

	want := send(t, "/v1/jobs/"+job.ID+"/trigger", `{}`)
	require.Equal(t, http.StatusTooManyRequests, want.Status)
	require.Equal(t, ErrorCodeEnqueueThrottled, want.Code)
	require.NotEmpty(t, want.RetryAfter)

	runs, workflowRuns := h.runs(t, projectID), h.count(t, `SELECT count(*)::int FROM workflow_runs WHERE project_id = $1`, projectID)
	for _, tt := range []struct{ name, path, body string }{
		{"a bulk trigger with a key", "/v1/jobs/" + job.ID + "/trigger/bulk", `{"items":[{"payload":{},"idempotency_key":"k"},{"payload":{}}]}`},
		{"a workflow trigger", "/v1/workflows/" + workflow.ID + "/trigger", `{"project_id":"` + projectID + `"}`},
		{"a retry of a workflow run", "/v1/workflow-runs/" + ended.ID + "/retry", `{}`},
		{"an event send to a prefix that resumes nothing", "/v1/events/prefix/throttled-b-/send", `{"payload":{}}`},
	} {
		t.Run("REST-090 "+tt.name+" over the enqueue rate answers like a job trigger", func(t *testing.T) {
			assert.Equal(t, want, send(t, tt.path, tt.body))
		})
	}

	t.Run("REST-090 a refused start leaves nothing behind", func(t *testing.T) {
		assert.Equal(t, runs, h.runs(t, projectID))
		assert.Equal(t, workflowRuns, h.count(t, `SELECT count(*)::int FROM workflow_runs WHERE project_id = $1`, projectID))
		assert.Equal(t, 3, h.waiting(t, waiting, "b"))
		assert.Equal(t, 3, h.count(t, `SELECT count(*)::int FROM event_triggers WHERE project_id = $1 AND status = $2`,
			projectID, domain.EventTriggerStatusWaiting))
	})
}
