//go:build integration

package e2e_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/rest"
	"strait/internal/testutil"
	"strait/internal/testutil/tracelog/pipetrace"
)

// costGateRig is a project with one job and a person who may answer its approvals. Every
// pipeline run it makes is checked against specs/pipelinerun when the test ends.
type costGateRig struct {
	*pipelineRig

	projectID, jobID string
}

const costGateApprover = "cost-approver@example.com"

func newCostGateRig(t *testing.T) *costGateRig {
	t.Helper()
	mustCleanWf(t)
	pipetrace.Watch(t, testEnv.DB.Pool)
	rig := &costGateRig{pipelineRig: newPipelineRig(t), projectID: testutil.ID("proj-cost-gate-" + newID())}
	rig.jobID = asString(t, wfCreateJob(t, rig.srv, rig.projectID, "Spend", "cost-gate-job-"+newID()), "id")
	_, err := testEnv.DB.Pool.Exec(context.Background(), `
		WITH role AS (
			INSERT INTO project_roles (project_id, name, permissions) VALUES ($1, 'approver', ARRAY[$2::text]) RETURNING id
		)
		INSERT INTO project_member_roles (project_id, user_id, role_id) SELECT $1, $3, id FROM role`,
		rig.projectID, domain.PermissionPipelinesWrite, costGateApprover)
	require.NoError(t, err)
	return rig
}

// gate is a job step whose estimated cost is always over its limit: without
// ClickHouse every job is estimated at a flat rate above one microusd.
func (r *costGateRig) gate(action string) map[string]any {
	step := map[string]any{"step_ref": "spend", "job_id": r.jobID, "cost_gate_threshold_microusd": 1, "cost_gate_timeout_secs": 600}
	if action != "" {
		step["cost_gate_default_action"] = action
	}
	return step
}

func (r *costGateRig) do(t *testing.T, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	return wfDoReqIn(r.srv, r.projectID, method, path, body)
}

// stepOf finds the step named ref in a list of steps of a response.
func stepOf(t *testing.T, steps any, ref string) map[string]any {
	t.Helper()
	list, ok := steps.([]any)
	require.True(t, ok, "steps is %T", steps)
	for _, s := range list {
		if step, ok := s.(map[string]any); ok && step["step_ref"] == ref {
			return step
		}
	}
	require.Failf(t, "no step", "%q is not in %v", ref, steps)
	return nil
}

func assertCostGate(t *testing.T, step map[string]any, threshold, timeout float64, action string) {
	t.Helper()
	assert.InDelta(t, threshold, step["cost_gate_threshold_microusd"], 0)
	if timeout == 0 {
		assert.NotContains(t, step, "cost_gate_timeout_secs")
	} else {
		assert.InDelta(t, timeout, step["cost_gate_timeout_secs"], 0)
	}
	if action == "" {
		assert.NotContains(t, step, "cost_gate_default_action")
		return
	}
	assert.Equal(t, action, step["cost_gate_default_action"])
}

// gateState is what the model of specs/cost-gate says about the step named spend
// of a run, read from the tables.
func gateState(t *testing.T, runID string) map[string]any {
	t.Helper()
	var status, approval string
	var asks, jobs int
	var started bool
	require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(), `
		SELECT s.status, s.started_at IS NOT NULL,
		       COALESCE((SELECT a.state FROM approvals a WHERE a.pipeline_step_run_id = s.id), 'none'),
		       (SELECT count(*) FROM approvals a WHERE a.pipeline_step_run_id = s.id),
		       (SELECT count(*) FROM runs r WHERE r.pipeline_step_run_id = s.id)
		FROM pipeline_step_runs s WHERE s.pipeline_run_id = $1 AND s.step_ref = 'spend'`, runID,
	).Scan(&status, &started, &approval, &asks, &jobs))
	step := map[string]string{string(domain.StepRunning): "started", string(domain.StepFailed): "refused"}[status]
	if step == "" {
		step = "ready"
		if approval == "pending" {
			step = "asking"
		}
	}
	model := map[string]string{"none": "none", "pending": "open", "approved": "given", "rejected": "refused"}[approval]
	return map[string]any{"step": step, "approval": model, "asks": asks, "jobs": jobs, "owed": false, "blocked": false}
}

func (r *costGateRig) approvalOf(t *testing.T, runID string) string {
	t.Helper()
	var id string
	require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(),
		`SELECT a.id::text FROM approvals a JOIN pipeline_step_runs s ON s.id = a.pipeline_step_run_id
		 WHERE s.pipeline_run_id = $1 AND s.step_ref = 'spend'`, runID).Scan(&id))
	return id
}

// answer decides the approval of the gate as the approver, through the API.
func (r *costGateRig) answer(t *testing.T, runID, verdict, reason string) {
	t.Helper()
	body, err := json.Marshal(map[string]string{"verdict": verdict, "reason_code": reason})
	require.NoError(t, err)
	req := authedRequest(http.MethodPost, "/v2/approvals/"+r.approvalOf(t, runID)+"/decide", string(body), r.projectID)
	req.Header.Set("X-Actor-Id", costGateApprover)
	w := httptest.NewRecorder()
	publicidtest.Customer(r.srv).ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
}

func (r *costGateRig) trigger(t *testing.T, pipelineID string) string {
	t.Helper()
	return asString(t, wfTriggerPipeline(t, r.srv, pipelineID, r.projectID, nil, nil), "id")
}

func createPipelineStatus(t *testing.T, srv *rest.Server, projectID string, steps []map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	body := map[string]any{"project_id": projectID, "name": "Gate", "slug": "cost-gate-bad-" + newID(), "steps": steps}
	return wfDoReqIn(srv, projectID, http.MethodPost, "/v2/pipelines/", mustJSON(t, body))
}

// The founder's decision of 2026-12-15: the API that creates and updates a
// pipeline takes the cost gate fields the engine reads.
func TestPipelineCostGateE2E(t *testing.T) {
	t.Run("PIPE-080 a cost gate set on create reads back, and an update and a draft change it", func(t *testing.T) {
		rig := newCostGateRig(t)
		wf := wfCreatePipeline(t, rig.srv, rig.projectID, "Gate", "cost-gate-"+newID(), []map[string]any{rig.gate("approve")})
		pipelineID := asString(t, wf, "id")
		assertCostGate(t, stepOf(t, wf["steps"], "spend"), 1, 600, "approve")

		w := rig.do(t, http.MethodGet, "/v2/pipelines/"+pipelineID, "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assertCostGate(t, stepOf(t, mustDecodeObject(t, w)["steps"], "spend"), 1, 600, "approve")

		changed := map[string]any{"step_ref": "spend", "job_id": rig.jobID, "cost_gate_threshold_microusd": 250, "cost_gate_timeout_secs": 60, "cost_gate_default_action": "reject"}
		w = rig.do(t, http.MethodPatch, "/v2/pipelines/"+pipelineID, mustJSON(t, map[string]any{"steps": []map[string]any{changed}}))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		w = rig.do(t, http.MethodGet, "/v2/pipelines/"+pipelineID, "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assertCostGate(t, stepOf(t, mustDecodeObject(t, w)["steps"], "spend"), 250, 60, "reject")

		drafted := map[string]any{"step_ref": "spend", "job_id": rig.jobID, "cost_gate_threshold_microusd": 9000}
		w = rig.do(t, http.MethodPut, "/v2/pipelines/"+pipelineID+"/draft", mustJSON(t, map[string]any{"definition": map[string]any{"steps": []map[string]any{drafted}}}))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		w = rig.do(t, http.MethodGet, "/v2/pipelines/"+pipelineID+"/draft", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		definition, ok := mustDecodeObject(t, w)["definition"].(map[string]any)
		require.True(t, ok)
		assertCostGate(t, stepOf(t, definition["steps"], "spend"), 9000, 0, "")
		w = rig.do(t, http.MethodPost, "/v2/pipelines/"+pipelineID+"/draft/publish", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		w = rig.do(t, http.MethodGet, "/v2/pipelines/"+pipelineID, "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		step := stepOf(t, mustDecodeObject(t, w)["steps"], "spend")
		assert.InDelta(t, 9000, step["cost_gate_threshold_microusd"], 0)
		assert.NotContains(t, step, "cost_gate_timeout_secs")
	})

	t.Run("PIPE-080 a cost gate the engine would misread is refused", func(t *testing.T) {
		rig := newCostGateRig(t)
		approval := map[string]any{"step_ref": "ok", "step_type": "approval", "approval_approvers": []string{costGateApprover}, "cost_gate_threshold_microusd": 5}
		for name, step := range map[string]map[string]any{
			"negative threshold":           {"step_ref": "spend", "job_id": rig.jobID, "cost_gate_threshold_microusd": -1},
			"negative timeout":             {"step_ref": "spend", "job_id": rig.jobID, "cost_gate_threshold_microusd": 5, "cost_gate_timeout_secs": -1},
			"timeout past the longest":     {"step_ref": "spend", "job_id": rig.jobID, "cost_gate_threshold_microusd": 5, "cost_gate_timeout_secs": domain.MaxEventTimeoutSecs + 1},
			"unknown action":               {"step_ref": "spend", "job_id": rig.jobID, "cost_gate_threshold_microusd": 5, "cost_gate_default_action": "skip"},
			"action without a threshold":   {"step_ref": "spend", "job_id": rig.jobID, "cost_gate_default_action": "approve"},
			"timeout without a threshold":  {"step_ref": "spend", "job_id": rig.jobID, "cost_gate_timeout_secs": 60},
			"a gate on a step with no job": approval,
		} {
			w := createPipelineStatus(t, rig.srv, rig.projectID, []map[string]any{step})
			assert.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", name, w.Body.String())
			assert.Contains(t, w.Body.String(), "cost_gate", name)
		}
		var n int
		require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(),
			`SELECT count(*) FROM pipelines WHERE project_id = $1`, rig.projectID).Scan(&n))
		assert.Zero(t, n)
	})

	t.Run("PIPE-080 a cost gate set over the API holds its job until it is approved", func(t *testing.T) {
		rig := newCostGateRig(t)
		wf := wfCreatePipeline(t, rig.srv, rig.projectID, "Gate", "cost-gate-"+newID(), []map[string]any{rig.gate("")})
		runID := rig.trigger(t, asString(t, wf, "id"))
		held := gateState(t, runID)
		assert.Equal(t, "asking", held["step"])
		assert.Equal(t, "open", held["approval"])
		assert.Equal(t, 0, held["jobs"])

		rig.fireTimers(t)
		assert.Equal(t, held, gateState(t, runID), "the gate holds until somebody answers")

		rig.answer(t, runID, "approve", approvals.ReasonAsRequested)
		started := gateState(t, runID)
		assert.Equal(t, "started", started["step"])
		assert.Equal(t, "given", started["approval"])
		assert.Equal(t, 1, started["jobs"])
		assert.Equal(t, 1, started["asks"])
	})

	t.Run("PIPE-080 a cost gate set over the API that is rejected runs nothing", func(t *testing.T) {
		rig := newCostGateRig(t)
		wf := wfCreatePipeline(t, rig.srv, rig.projectID, "Gate", "cost-gate-"+newID(), []map[string]any{rig.gate("approve")})
		runID := rig.trigger(t, asString(t, wf, "id"))
		rig.answer(t, runID, "reject", approvals.ReasonTooRisky)
		refused := gateState(t, runID)
		assert.Equal(t, "refused", refused["step"])
		assert.Equal(t, 0, refused["jobs"])
	})
}
