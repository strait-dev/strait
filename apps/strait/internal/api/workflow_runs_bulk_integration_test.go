//go:build integration

package api

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// A bulk replay or cancel with an environment-bound key checks every run of the
// request against the key's environment: a run of another environment or a
// missing run is answered as not found, the run of the key's environment is
// replayed or canceled, and the result slots stay in the requested order.
func TestBulkWorkflowRunsHoldTheKeysEnvironment(t *testing.T) {
	p := newBoundProject(t, "bulk-workflow-env")
	job := func(environmentID, slug string) string {
		return p.send(t, http.MethodPost, "/v1/jobs", p.project, map[string]any{
			"project_id": p.id, "environment_id": environmentID, "name": slug, "slug": slug,
			"endpoint_url": "https://example.com/run",
		}, http.StatusCreated)
	}
	aaJob := job(p.aaID, "bulk-aa")
	bbJob := job(p.bbID, "bulk-bb")
	workflow := func(key, slug, jobID string) string {
		return p.send(t, http.MethodPost, "/v1/workflows", key, map[string]any{
			"project_id": p.id, "name": slug, "slug": slug,
			"steps": []map[string]any{{"step_ref": "work", "step_type": "job", "job_id": jobID}},
		}, http.StatusCreated)
	}
	aaWorkflow := workflow(p.aa, "bulk-aa-wf", aaJob)
	bbWorkflow := workflow(p.bb, "bulk-bb-wf", bbJob)
	trigger := func(key, workflowID string) string {
		return p.send(t, http.MethodPost, "/v1/workflows/"+workflowID+"/trigger", key,
			map[string]any{"project_id": p.id}, http.StatusCreated)
	}
	cancel := func(key, runID string) {
		p.send(t, http.MethodDelete, "/v1/workflow-runs/"+runID, key, nil, http.StatusOK)
	}
	retriesOf := func(runID string) int {
		return p.count(t, `SELECT count(*) FROM workflow_runs WHERE retry_of_run_id = $1`, runID)
	}

	t.Run("ACC-155 bulk replay keeps only the run of the key's environment", func(t *testing.T) {
		aaRun := trigger(p.aa, aaWorkflow)
		cancel(p.aa, aaRun)
		bbRun := trigger(p.bb, bbWorkflow)
		cancel(p.bb, bbRun)
		missing := testutil.ID("bulk-env-missing")
		body, err := json.Marshal(map[string][]string{"workflow_run_ids": {aaRun, bbRun, missing}})
		require.NoError(t, err)

		rec := p.bearer(http.MethodPost, "/v1/workflow-runs/bulk-replay", p.aa, string(body))

		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var answer bulkReplayAnswer
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer), rec.Body.String())
		require.Len(t, answer.Results, 3)
		assert.Equal(t, aaRun, answer.Results[0].OriginalRunID)
		assert.Equal(t, "replayed", answer.Results[0].Status, answer.Results[0].Error)
		assert.Equal(t, bbRun, answer.Results[1].OriginalRunID)
		assert.Equal(t, "failed", answer.Results[1].Status)
		assert.Equal(t, "workflow run not found", answer.Results[1].Error)
		assert.Equal(t, missing, answer.Results[2].OriginalRunID)
		assert.Equal(t, "failed", answer.Results[2].Status)
		assert.Equal(t, "workflow run not found", answer.Results[2].Error)
		assert.Equal(t, 1, answer.Replayed)
		assert.Equal(t, 1, retriesOf(aaRun))
		assert.Zero(t, retriesOf(bbRun))
	})

	t.Run("ACC-155 bulk cancel leaves out a run of another environment or a missing run", func(t *testing.T) {
		aaRun := trigger(p.aa, aaWorkflow)
		bbRun := trigger(p.bb, bbWorkflow)
		missing := testutil.ID("bulk-env-cancel-missing")
		body, err := json.Marshal(map[string][]string{"workflow_run_ids": {aaRun, bbRun, missing}})
		require.NoError(t, err)

		rec := p.bearer(http.MethodPost, "/v1/workflow-runs/bulk-cancel", p.aa, string(body))

		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var answer struct {
			Canceled int `json:"canceled"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer), rec.Body.String())
		assert.Equal(t, 1, answer.Canceled)
		assert.Equal(t, 1, p.count(t, `SELECT count(*) FROM workflow_runs WHERE id = $1 AND status = 'canceled'`, aaRun))
		assert.Zero(t, p.count(t, `SELECT count(*) FROM workflow_runs WHERE id = $1 AND status = 'canceled'`, bbRun))
	})

	t.Run("ACC-155 a project key replays runs of both workflows in request order", func(t *testing.T) {
		aaRun := trigger(p.aa, aaWorkflow)
		cancel(p.aa, aaRun)
		bbRun := trigger(p.bb, bbWorkflow)
		cancel(p.bb, bbRun)
		body, err := json.Marshal(map[string][]string{"workflow_run_ids": {bbRun, aaRun}})
		require.NoError(t, err)

		rec := p.bearer(http.MethodPost, "/v1/workflow-runs/bulk-replay", p.project, string(body))

		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var answer bulkReplayAnswer
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer), rec.Body.String())
		require.Len(t, answer.Results, 2)
		assert.Equal(t, bbRun, answer.Results[0].OriginalRunID)
		assert.Equal(t, "replayed", answer.Results[0].Status, answer.Results[0].Error)
		assert.Equal(t, aaRun, answer.Results[1].OriginalRunID)
		assert.Equal(t, "replayed", answer.Results[1].Status, answer.Results[1].Error)
		assert.Equal(t, 1, retriesOf(aaRun))
		assert.Equal(t, 1, retriesOf(bbRun))
	})
}
