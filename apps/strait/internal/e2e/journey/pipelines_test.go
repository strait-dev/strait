//go:build integration

package journey

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/domain"
)

// approver is the actor that answers the approval steps of the journeys.
const approver = "journey-approver"

// runStep is one step of a pipeline run as GET /v2/runs/{run_id}/steps answers it.
type runStep struct {
	ID         string          `json:"id"`
	StepRef    string          `json:"step_ref"`
	Status     string          `json:"status"`
	Attempt    int             `json:"attempt"`
	Error      string          `json:"error"`
	Output     json.RawMessage `json:"output"`
	StartedAt  *time.Time      `json:"started_at"`
	FinishedAt *time.Time      `json:"finished_at"`
	Pipeline   *struct {
		JobRunID *string `json:"job_run_id"`
	} `json:"pipeline"`
}

// pipelineRun is a pipeline run as GET /v2/runs/{run_id} answers it.
type pipelineRun struct {
	run

	ReplayOfRunID *string `json:"replay_of_run_id"`
	Pipeline      struct {
		UndoStatus *string `json:"undo_status"`
	} `json:"pipeline"`
}

// createPipeline creates a pipeline of steps and returns its id.
func (j *journey) createPipeline(slug string, steps []map[string]any, fields map[string]any) string {
	j.t.Helper()
	body := map[string]any{"project_id": j.ProjectID(), "name": slug, "slug": slug, "steps": steps}
	maps.Copy(body, fields)
	var out struct {
		ID string `json:"id"`
	}
	j.must(http.MethodPost, "/v2/pipelines", body, http.StatusCreated, &out)
	require.NotEmpty(j.t, out.ID)
	return out.ID
}

// triggerPipeline starts a run of a pipeline with payload and returns its id.
func (j *journey) triggerPipeline(pipelineID string, payload any) string {
	j.t.Helper()
	var out struct {
		ID string `json:"id"`
	}
	j.must(http.MethodPost, "/v2/pipelines/"+pipelineID+"/trigger",
		map[string]any{"project_id": j.ProjectID(), "payload": payload}, http.StatusCreated, &out)
	require.NotEmpty(j.t, out.ID)
	return out.ID
}

// getPipelineRun reads one pipeline run.
func (j *journey) getPipelineRun(id string) pipelineRun {
	j.t.Helper()
	var r pipelineRun
	j.must(http.MethodGet, "/v2/runs/"+id, nil, http.StatusOK, &r)
	return r
}

// steps reads the steps of a pipeline run by ref.
func (j *journey) steps(runID string) map[string]runStep {
	j.t.Helper()
	out := map[string]runStep{}
	for _, raw := range j.page("/v2/runs/" + runID + "/steps") {
		var s runStep
		require.NoError(j.t, json.Unmarshal(raw, &s))
		out[s.StepRef] = s
	}
	return out
}

// waitStep reads a run's step until done holds.
func (j *journey) waitStep(runID, ref string, within time.Duration, what string, done func(runStep) bool) runStep {
	j.t.Helper()
	var last runStep
	j.eventually(within, fmt.Sprintf("step %s of run %s %s", ref, runID, what), func() bool {
		last = j.steps(runID)[ref]
		return done(last)
	}, func() string { return fmt.Sprintf("last read: %+v", last) })
	return last
}

// statuses is the status of each step of a run, by ref.
func statuses(steps map[string]runStep) map[string]string {
	out := make(map[string]string, len(steps))
	for ref, s := range steps {
		out[ref] = s.Status
	}
	return out
}

// addApprover gives the actor a project role that may decide approvals. The
// row is written directly, as the stack's project is.
func (j *journey) addApprover(actor string) {
	j.t.Helper()
	_, err := j.DB.Exec(j.ctx(), `
		WITH approvers AS (
			INSERT INTO project_roles (id, project_id, name, permissions) VALUES ($1::uuid, $1, 'journey approvers', ARRAY[$3::text])
			ON CONFLICT DO NOTHING RETURNING id
		)
		INSERT INTO project_member_roles (project_id, user_id, role_id) SELECT $1, $2, id FROM approvers`,
		j.ProjectID(), actor, domain.PermissionApprovalsDecide)
	require.NoError(j.t, err, "add the approver")
}

// pendingApproval waits for the pending approval of a pipeline run and returns its id.
func (j *journey) pendingApproval(runID string) string {
	j.t.Helper()
	var approvalID string
	j.eventually(30*time.Second, "a pending approval of run "+runID, func() bool {
		for _, raw := range j.page("/v2/approvals?status=pending") {
			var a struct {
				ID    string `json:"id"`
				RunID string `json:"run_id"`
			}
			require.NoError(j.t, json.Unmarshal(raw, &a))
			if a.RunID == runID {
				approvalID = a.ID
				return true
			}
		}
		return false
	}, nil)
	return approvalID
}

// approve approves the pending approval of one step of a pipeline run as actor.
func (j *journey) approve(runID, stepRef, actor string) {
	j.t.Helper()
	approvalID := j.pendingApproval(runID)
	header := http.Header{"X-Actor-Id": {actor}}
	resp := j.callWith(header, http.MethodPost, "/v2/approvals/"+approvalID+"/decide",
		map[string]any{"verdict": approvals.VerdictApprove, "reason_code": approvals.ReasonAsRequested})
	require.Equal(j.t, http.StatusOK, resp.Status, "approve %s: %s", stepRef, resp.Body)
}

// parentOutputs reads parent_outputs from the payload a step's job was called with.
func parentOutputs(t *testing.T, body []byte) map[string]json.RawMessage {
	t.Helper()
	var payload struct {
		ParentOutputs map[string]json.RawMessage `json:"parent_outputs"`
	}
	require.NoError(t, json.Unmarshal(body, &payload), "payload %s", body)
	return payload.ParentOutputs
}

// TestE2E021_FanOutFanIn runs three steps in parallel and a join that depends
// on all of them: the join is called only after the slowest answered, and its
// payload holds the output of each under parent_outputs.
func TestE2E021_FanOutFanIn(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	branch := func(out string, wait time.Duration) *customer {
		return j.newCustomer(func(w http.ResponseWriter, r *http.Request, _ customerCall) int {
			select {
			case <-time.After(wait):
			case <-r.Context().Done():
				return 0
			}
			return reply(w, http.StatusOK, out)
		})
	}
	a, b, c := branch(`{"a":1}`, 0), branch(`{"b":2}`, 2*time.Second), branch(`{"c":3}`, 0)
	join := j.newCustomer(func(w http.ResponseWriter, _ *http.Request, _ customerCall) int {
		return reply(w, http.StatusOK, `{"joined":true}`)
	})
	steps := []map[string]any{
		{"step_ref": "a", "job_id": j.createJob(name("e2e021-a"), a.URL(), nil)},
		{"step_ref": "b", "job_id": j.createJob(name("e2e021-b"), b.URL(), nil)},
		{"step_ref": "c", "job_id": j.createJob(name("e2e021-c"), c.URL(), nil)},
		{"step_ref": "join", "job_id": j.createJob(name("e2e021-join"), join.URL(), nil), "depends_on": []string{"a", "b", "c"}},
	}
	pipelineID := j.createPipeline(name("e2e021"), steps, nil)

	runID := j.triggerPipeline(pipelineID, map[string]any{"order": "o-21"})
	done := j.waitEnded(runID, 2*time.Minute)
	require.Equal(t, "completed", done.Status, "error %q", done.Error)
	assert.Equal(t, map[string]string{"a": "completed", "b": "completed", "c": "completed", "join": "completed"},
		statuses(j.steps(runID)))

	require.Len(t, join.Calls(), 1, "the join runs once")
	joined := join.Calls()[0]
	for name, branch := range map[string]*customer{"a": a, "b": b, "c": c} {
		calls := branch.Calls()
		require.Len(t, calls, 1, "step %s runs once", name)
		assert.False(t, joined.At.Before(calls[0].Done), "the join was called at %s, before step %s answered at %s",
			joined.At, name, calls[0].Done)
	}
	outputs := parentOutputs(t, joined.Body)
	require.Len(t, outputs, 3, "the join gets every branch's output: %s", joined.Body)
	assert.JSONEq(t, `{"a":1}`, string(outputs["a"]))
	assert.JSONEq(t, `{"b":2}`, string(outputs["b"]))
	assert.JSONEq(t, `{"c":3}`, string(outputs["c"]))
}

// TestE2E026_SkipAndForceCompleteStep has an operator skip an approval step and
// force-complete a step that waits for an event: the run goes on to its last
// step, which gets the forced result, and the audit log has an entry for each
// action.
func TestE2E026_SkipAndForceCompleteStep(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	finish := j.newCustomer(answerOK)
	steps := []map[string]any{
		{
			"step_ref": "review", "step_type": string(domain.PipelineStepTypeApproval),
			"approval_approvers": []string{approver}, "approval_timeout_secs": 3600,
		},
		{
			"step_ref": "signal", "step_type": string(domain.PipelineStepTypeWaitForEvent),
			"event_key": name("e2e026-signal"), "event_timeout_secs": 3600,
		},
		{
			"step_ref": "finish", "job_id": j.createJob(name("e2e026-finish"), finish.URL(), nil),
			"depends_on": []string{"review", "signal"},
		},
	}
	pipelineID := j.createPipeline(name("e2e026"), steps, nil)
	runID := j.triggerPipeline(pipelineID, map[string]any{"order": "o-26"})

	waiting := func(s runStep) bool { return s.Status == string(domain.StepWaiting) }
	review := j.waitStep(runID, "review", 30*time.Second, "waits", waiting)
	signal := j.waitStep(runID, "signal", 30*time.Second, "waits", waiting)

	var skipped runStep
	j.must(http.MethodPost, "/v2/runs/"+runID+"/steps/review/skip", map[string]any{"reason": "reviewed by phone"},
		http.StatusOK, &skipped)
	assert.Equal(t, string(domain.StepSkipped), skipped.Status)
	var forced runStep
	j.must(http.MethodPost, "/v2/runs/"+runID+"/steps/signal/force-complete", map[string]any{"result": map[string]any{"ok": true}},
		http.StatusOK, &forced)
	assert.Equal(t, string(domain.StepCompleted), forced.Status)

	done := j.waitEnded(runID, time.Minute)
	assert.Equal(t, "completed", done.Status, "error %q", done.Error)
	assert.Equal(t, map[string]string{"review": "skipped", "signal": "completed", "finish": "completed"}, statuses(j.steps(runID)))
	require.Len(t, finish.Calls(), 1, "the run goes on to its last step")
	outputs := parentOutputs(t, finish.Calls()[0].Body)
	assert.JSONEq(t, `{"ok":true}`, string(outputs["signal"]), "the last step gets the forced result")

	actions := map[string]string{}
	for _, raw := range j.page("/v2/audit-events?resource_type=pipeline_step") {
		var e struct {
			Action     string `json:"action"`
			ResourceID string `json:"resource_id"`
		}
		require.NoError(t, json.Unmarshal(raw, &e))
		actions[e.Action] = e.ResourceID
	}
	t.Logf("E2E-026 audit entries of steps: %v", actions)
	if assert.Contains(t, actions, domain.AuditActionPipelineStepSkipped) {
		assert.Equal(t, review.ID, actions[domain.AuditActionPipelineStepSkipped], "the skip names its step")
	}
	if assert.Contains(t, actions, domain.AuditActionPipelineStepForceCompleted) {
		assert.Equal(t, signal.ID, actions[domain.AuditActionPipelineStepForceCompleted], "the force-complete names its step")
	}
}

// TestE2E029_SubPipelineStep runs a step that is a pipeline of its own: the
// parent waits for the child run, which is linked to it, and its next step gets
// the child's result.
func TestE2E029_SubPipelineStep(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	inner := j.newCustomer(func(w http.ResponseWriter, _ *http.Request, _ customerCall) int {
		time.Sleep(time.Second)
		return reply(w, http.StatusOK, `{"shipped":"box-29"}`)
	})
	after := j.newCustomer(answerOK)
	childID := j.createPipeline(name("e2e029-child"), []map[string]any{
		{"step_ref": "ship", "job_id": j.createJob(name("e2e029-ship"), inner.URL(), nil)},
	}, nil)
	parentID := j.createPipeline(name("e2e029-parent"), []map[string]any{
		{"step_ref": "child", "step_type": string(domain.PipelineStepTypeSubPipeline), "sub_pipeline_id": childID},
		{"step_ref": "after", "job_id": j.createJob(name("e2e029-after"), after.URL(), nil), "depends_on": []string{"child"}},
	}, nil)

	runID := j.triggerPipeline(parentID, map[string]any{"order": "o-29"})
	done := j.waitEnded(runID, 2*time.Minute)
	require.Equal(t, "completed", done.Status, "error %q", done.Error)

	var children []pipelineRun
	for _, raw := range j.page("/v2/runs?parent_run_id=" + runID) {
		var r pipelineRun
		require.NoError(t, json.Unmarshal(raw, &r))
		if r.Kind == "pipeline" {
			children = append(children, r)
		}
	}
	require.Len(t, children, 1, "the step starts one child run")
	child := j.getPipelineRun(children[0].ID)
	assert.Equal(t, "completed", child.Status)
	assert.Equal(t, childID, child.Target.ID)
	require.NotNil(t, child.FinishedAt)
	require.NotNil(t, done.FinishedAt)
	assert.False(t, done.FinishedAt.Before(*child.FinishedAt), "the parent ended before its child")

	require.Len(t, after.Calls(), 1)
	require.Len(t, inner.Calls(), 1)
	assert.False(t, after.Calls()[0].At.Before(inner.Calls()[0].Done), "the parent went on before the child's step answered")
	outputs := parentOutputs(t, after.Calls()[0].Body)
	t.Logf("E2E-029 the step after the child got %s", outputs["child"])
	assert.Contains(t, string(outputs["child"]), "box-29", "the parent gets the child's result")
}

// TestPIPE200_DefineTriggerApproveFailUndoReplay drives a pipeline through the
// REST API: a run waits for an approval, is approved, fails on its last step,
// is undone in reverse dependency order, and is replayed to completion. The
// states and step rows match at each stage.
func TestPIPE200_DefineTriggerApproveFailUndoReplay(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	j.addApprover(approver)
	ok := func(out string) *customer {
		return j.newCustomer(func(w http.ResponseWriter, _ *http.Request, _ customerCall) int {
			return reply(w, http.StatusOK, out)
		})
	}
	reserve, charge := ok(`{"reserved":"r-1"}`), ok(`{"charged":"c-1"}`)
	var shipFails atomic.Bool
	shipFails.Store(true)
	ship := j.newCustomer(func(w http.ResponseWriter, _ *http.Request, _ customerCall) int {
		if shipFails.Load() {
			return reply(w, http.StatusInternalServerError, `{"error":"carrier down"}`)
		}
		return reply(w, http.StatusOK, `{"shipped":true}`)
	})
	undo := ok(`{"undone":true}`)
	undoJob := j.createJob(name("pipe200-undo"), undo.URL(), nil)
	once := map[string]any{"max_attempts": 1}
	steps := []map[string]any{
		{"step_ref": "reserve", "job_id": j.createJob(name("pipe200-reserve"), reserve.URL(), nil), "undo_job_id": undoJob},
		{
			"step_ref": "charge", "job_id": j.createJob(name("pipe200-charge"), charge.URL(), nil), "undo_job_id": undoJob,
			"depends_on": []string{"reserve"},
		},
		{
			"step_ref": "review", "step_type": string(domain.PipelineStepTypeApproval), "depends_on": []string{"charge"},
			"approval_approvers": []string{approver}, "approval_timeout_secs": 3600,
		},
		{
			"step_ref": "ship", "job_id": j.createJob(name("pipe200-ship"), ship.URL(), once), "depends_on": []string{"review"},
			"retry_max_attempts": 1,
		},
	}
	pipelineID := j.createPipeline(name("pipe200"), steps, nil)

	runID := j.triggerPipeline(pipelineID, map[string]any{"order": "o-200"})
	j.eventually(30*time.Second, "the steps before the approval to complete", func() bool {
		st := j.steps(runID)
		return st["reserve"].Status == string(domain.StepCompleted) && st["charge"].Status == string(domain.StepCompleted)
	}, func() string { return fmt.Sprintf("%v", statuses(j.steps(runID))) })
	j.pendingApproval(runID)
	held := statuses(j.steps(runID))
	t.Logf("PIPE-200 steps while the approval is pending: %v", held)
	assert.Equal(t, string(domain.StepWaiting), held["review"], "the approval step waits")
	assert.Contains(t, []string{string(domain.StepPending), string(domain.StepWaiting)}, held["ship"], "the step after the approval has not started")
	assert.Equal(t, "running", j.getRun(runID).Status)
	assert.Empty(t, ship.Calls(), "no step after the approval runs before it")

	j.approve(runID, "review", approver)
	failed := j.waitEnded(runID, time.Minute)
	require.Equal(t, "failed", failed.Status, "the run fails on its last step")
	assert.Equal(t, map[string]string{"reserve": "completed", "charge": "completed", "review": "completed", "ship": "failed"},
		statuses(j.steps(runID)))

	var undoing pipelineRun
	j.must(http.MethodPost, "/v2/runs/"+runID+"/undo", nil, http.StatusOK, &undoing)
	assert.Equal(t, "failed", undoing.Status, "an undo leaves the run's status")
	if assert.NotNil(t, undoing.Pipeline.UndoStatus) {
		assert.Equal(t, "running", *undoing.Pipeline.UndoStatus)
	}
	j.eventually(time.Minute, "the undo to end", func() bool {
		s := j.getPipelineRun(runID).Pipeline.UndoStatus
		return s != nil && *s != "running"
	}, nil)
	undone := j.getPipelineRun(runID)
	require.NotNil(t, undone.Pipeline.UndoStatus)
	assert.Equal(t, "done", *undone.Pipeline.UndoStatus)

	undoCalls := undo.Calls()
	order := make([]string, 0, len(undoCalls))
	for _, call := range undoCalls {
		var in struct {
			StepRef            string          `json:"step_ref"`
			OriginalStepOutput json.RawMessage `json:"original_step_output"`
		}
		require.NoError(t, json.Unmarshal(call.Body, &in), "undo payload %s", call.Body)
		order = append(order, in.StepRef)
		switch in.StepRef {
		case "charge":
			assert.JSONEq(t, `{"charged":"c-1"}`, string(in.OriginalStepOutput))
		case "reserve":
			assert.JSONEq(t, `{"reserved":"r-1"}`, string(in.OriginalStepOutput))
		}
	}
	assert.Equal(t, []string{"charge", "reserve"}, order, "completed steps are undone once each, in reverse dependency order")

	shipFails.Store(false)
	var replay pipelineRun
	j.must(http.MethodPost, "/v2/runs/"+runID+"/replay", map[string]any{"from": "start"}, http.StatusCreated, &replay)
	require.NotEmpty(t, replay.ID)
	assert.NotEqual(t, runID, replay.ID)
	done := j.waitRun(replay.ID, 2*time.Minute, "waits or ends", func(r run) bool {
		if r.terminal() {
			return true
		}
		st := j.steps(replay.ID)
		return st["charge"].Status == string(domain.StepCompleted) && st["review"].Status == string(domain.StepWaiting)
	})
	if !done.terminal() {
		j.approve(replay.ID, "review", approver)
		done = j.waitEnded(replay.ID, time.Minute)
	}
	assert.Equal(t, "completed", done.Status, "the replay completes, error %q", done.Error)
	replayed := j.getPipelineRun(replay.ID)
	if assert.NotNil(t, replayed.ReplayOfRunID) {
		assert.Equal(t, runID, *replayed.ReplayOfRunID, "the replay names the run it replays")
	}
	assert.Equal(t, map[string]string{"reserve": "completed", "charge": "completed", "review": "completed", "ship": "completed"},
		statuses(j.steps(replay.ID)))
	assert.Equal(t, "failed", j.getRun(runID).Status, "the replayed run keeps its status")
	assert.Len(t, reserve.Calls(), 2, "the replay from the start runs the first step again")
	assert.True(t, slices.ContainsFunc(ship.Calls(), func(c customerCall) bool { return c.Status == http.StatusOK }),
		"the replay's last step succeeds")
}
