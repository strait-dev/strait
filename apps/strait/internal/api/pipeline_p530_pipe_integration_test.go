//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// simulation is the part of the answer of the simulate route that the rows read.
type simulation struct {
	Mode          string `json:"mode"`
	Status        string `json:"status"`
	ExecutionPlan []struct {
		StepRef       string `json:"step_ref"`
		Status        string `json:"status"`
		Order         int    `json:"order"`
		ParallelGroup int    `json:"parallel_group"`
		Error         string `json:"error"`
		Cost          int64  `json:"estimated_cost_microusd"`
	} `json:"execution_plan"`
	DAG struct {
		Nodes []struct {
			StepRef string `json:"step_ref"`
			Group   int    `json:"parallel_group"`
		} `json:"nodes"`
		Edges []struct {
			From string `json:"from"`
			To   string `json:"to"`
		} `json:"edges"`
	} `json:"dag"`
	Cost             int64           `json:"estimated_cost_microusd"`
	ConditionResults map[string]bool `json:"condition_results"`
	FailurePaths     []struct {
		StepRef string `json:"step_ref"`
	} `json:"failure_paths"`
	UndoOrder      []string `json:"undo_order"`
	PredictedOrder []string `json:"predicted_order"`
}

func (s simulation) step(ref string) (status string, group int) {
	for _, step := range s.ExecutionPlan {
		if step.StepRef == ref {
			return step.Status, step.ParallelGroup
		}
	}
	return "", -1
}

// PIPE-166 to PIPE-171: the simulate route plays the live pipeline of the caller in memory:
// the order, the parallel groups, the branches taken, the cost and the graph, a failure
// injected into a step with its policy and undo, and a request it refuses.
func TestPipelineSimulateRoute_PIPE166_PIPE171(t *testing.T) {
	ctx := context.Background()
	api := newReplayAPI(t)
	project, linear := api.toolsPipeline(t, "simulate-route")
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &project})
	undo := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &project})

	define := func(t *testing.T, slug, extra, steps string) string {
		t.Helper()
		rec := api.internal(http.MethodPost, "/v1/pipelines", project,
			`{"project_id":"`+project+`","name":"`+slug+`","slug":"`+slug+`",`+extra+`"steps":[`+steps+`]}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		return jsonField(t, rec.Body.String(), "id")
	}
	step := func(ref, more string, dependsOn ...string) string {
		deps, err := json.Marshal(dependsOn)
		require.NoError(t, err)
		return `{"step_ref":"` + ref + `","job_id":"` + job.ID + `","depends_on":` + string(deps) + more + `}`
	}
	play := func(t *testing.T, pipelineID, body string) (simulation, *httptest.ResponseRecorder) {
		t.Helper()
		rec := api.internal(http.MethodPost, "/v1/pipelines/"+pipelineID+"/simulate", project, body)
		var got simulation
		if rec.Code == http.StatusOK {
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got), rec.Body.String())
		}
		return got, rec
	}

	t.Run("PIPE-166 a linear pipeline is played in order, and an empty request is a dry run", func(t *testing.T) {
		got, rec := play(t, linear, `{}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, "dry_run", got.Mode)
		assert.Equal(t, string(domain.WfStatusCompleted), got.Status)
		assert.Equal(t, []string{"charge", "ship"}, got.PredictedOrder)
		require.Len(t, got.ExecutionPlan, 2)
		assert.Equal(t, "charge", got.ExecutionPlan[0].StepRef)
		assert.Less(t, got.ExecutionPlan[0].Order, got.ExecutionPlan[1].Order)
		assert.NotEqual(t, got.ExecutionPlan[0].ParallelGroup, got.ExecutionPlan[1].ParallelGroup)
	})

	t.Run("PIPE-166 a parallel pipeline puts the steps that can go together in one group", func(t *testing.T) {
		id := define(t, "parallel", "", strings.Join([]string{
			step("a", ""), step("b", "", "a"), step("c", "", "a"), step("d", "", "b", "c"),
		}, ","))
		got, rec := play(t, id, `{}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		_, b := got.step("b")
		_, c := got.step("c")
		_, d := got.step("d")
		assert.Equal(t, b, c, "b and c wait for the same step")
		assert.Greater(t, d, b)
		assert.Len(t, got.DAG.Nodes, 4)
		assert.Len(t, got.DAG.Edges, 4)
	})

	t.Run("PIPE-166 a conditional pipeline takes the branch its condition allows", func(t *testing.T) {
		when := func(status string) string {
			return `,"condition":{"type":"step_status","step_ref":"a","status":"` + status + `"}`
		}
		id := define(t, "conditional", "", strings.Join([]string{
			step("a", ""), step("yes", when("completed"), "a"), step("no", when("failed"), "a"),
		}, ","))
		got, rec := play(t, id, `{}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		yes, _ := got.step("yes")
		no, _ := got.step("no")
		assert.Equal(t, string(domain.StepCompleted), yes)
		assert.Equal(t, string(domain.StepSkipped), no)
		assert.Equal(t, map[string]bool{"yes": true, "no": false}, got.ConditionResults)
	})

	t.Run("PIPE-167 the cost sums the steps and the graph holds every step", func(t *testing.T) {
		got, rec := play(t, linear, `{}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var sum int64
		for _, planned := range got.ExecutionPlan {
			assert.Positive(t, planned.Cost, planned.StepRef)
			sum += planned.Cost
		}
		assert.Equal(t, sum, got.Cost)
		require.Len(t, got.DAG.Nodes, 2)
		require.Len(t, got.DAG.Edges, 1)
		assert.Equal(t, "charge", got.DAG.Edges[0].From)
		assert.Equal(t, "ship", got.DAG.Edges[0].To)
	})

	t.Run("PIPE-168 a failure injected into a step fails it with the message, and the policy shows", func(t *testing.T) {
		got, rec := play(t, linear, `{"mode":"failure_injection","failure_injection":{"charge":"card declined"}}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, "failure_injection", got.Mode)
		assert.Equal(t, string(domain.WfStatusFailed), got.Status)
		charge, _ := got.step("charge")
		ship, _ := got.step("ship")
		assert.Equal(t, string(domain.StepFailed), charge)
		assert.Equal(t, string(domain.StepCanceled), ship, "fail_pipeline cancels what is left")
		assert.Equal(t, "card declined", got.ExecutionPlan[0].Error)
		require.NotEmpty(t, got.FailurePaths)

		id := define(t, "skip-policy", "", strings.Join([]string{
			step("a", `,"on_failure":"skip_dependents"`), step("b", "", "a"), step("c", ""),
		}, ","))
		got, rec = play(t, id, `{"mode":"failure_injection","failure_injection":{"a":"boom"}}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		b, _ := got.step("b")
		c, _ := got.step("c")
		assert.Equal(t, string(domain.StepSkipped), b)
		assert.Equal(t, string(domain.StepCompleted), c, "an independent step goes on")
	})

	t.Run("PIPE-168 an injected failure shows the undo of the steps that completed", func(t *testing.T) {
		id := define(t, "undo", `"undo_on_failure":true,`, step("reserve", `,"compensation_job_id":"`+undo.ID+`"`)+","+step("charge", "", "reserve"))
		got, rec := play(t, id, `{"mode":"failure_injection","failure_injection":{"charge":"declined"}}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, []string{"reserve"}, got.UndoOrder)
	})

	t.Run("PIPE-169 a mode that does not exist, an injection with the wrong mode and a step that is not there are refused", func(t *testing.T) {
		for body, want := range map[string]int{
			`{"mode":"chaos"}`: http.StatusBadRequest,
			`{"mode":"dry_run","failure_injection":{"charge":"x"}}`:                    http.StatusBadRequest,
			`{"mode":"failure_injection","failure_injection":{"gone":"x"}}`:            http.StatusBadRequest,
			`{"mode":"failure_injection","failure_injection":{"charge":"x","no":"y"}}`: http.StatusBadRequest,
		} {
			rec := api.internal(http.MethodPost, "/v1/pipelines/"+linear+"/simulate", project, body)
			assert.Equal(t, want, rec.Code, body+": "+rec.Body.String())
		}
		long := strings.Repeat("x", maxInjectedError+1)
		rec := api.internal(http.MethodPost, "/v1/pipelines/"+linear+"/simulate", project,
			`{"mode":"failure_injection","failure_injection":{"charge":"`+long+`"}}`)
		assert.Equal(t, http.StatusBadRequest, rec.Code, "an error injected that is too long")
	})

	t.Run("PIPE-170 an empty payload, a null one and a huge one are answered, and the mode is kept", func(t *testing.T) {
		for _, body := range []string{`{}`, `{"payload":null}`, `{"payload":{}}`} {
			got, rec := play(t, linear, body)
			require.Equal(t, http.StatusOK, rec.Code, body+": "+rec.Body.String())
			assert.Equal(t, "dry_run", got.Mode)
		}
		huge := `{"payload":{"blob":"` + strings.Repeat("x", 5<<20) + `"}}`
		rec := api.internal(http.MethodPost, "/v1/pipelines/"+linear+"/simulate", project, huge)
		assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, "a payload of 5 MB is refused, not played")
	})

	t.Run("PIPE-171 sandbox plays the plan of a dry run and says its own mode", func(t *testing.T) {
		dry, _ := play(t, linear, `{"mode":"dry_run"}`)
		sandbox, rec := play(t, linear, `{"mode":"sandbox"}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, "sandbox", sandbox.Mode)
		assert.Equal(t, dry.Status, sandbox.Status)
		assert.Equal(t, dry.PredictedOrder, sandbox.PredictedOrder)
		assert.Equal(t, dry.Cost, sandbox.Cost)
	})

	t.Run("PIPE-166 a pipeline of another project is not found", func(t *testing.T) {
		other := testutil.ID("simulate-route-other")
		require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: other, OrgID: "org-" + other, Name: "other"}))
		rec := api.internal(http.MethodPost, "/v1/pipelines/"+linear+"/simulate", other, `{}`)
		assert.Equal(t, http.StatusNotFound, rec.Code)
	})
}

// PIPE-032: a condition that cannot be evaluated is refused when the pipeline is defined or
// updated, with the step named, and never reaches a run.
func TestPipelineDefineRefusesABadCondition_PIPE032(t *testing.T) {
	ctx := context.Background()
	api := newReplayAPI(t)
	project := testutil.ID("define-condition")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-define-condition", Name: "define"}))
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &project})
	define := func(slug, condition string) *httptest.ResponseRecorder {
		return api.internal(http.MethodPost, "/v1/pipelines", project, `{"project_id":"`+project+`","name":"`+slug+`","slug":"`+slug+`","steps":[
			{"step_ref":"a","job_id":"`+job.ID+`"},
			{"step_ref":"b","job_id":"`+job.ID+`","depends_on":["a"],"condition":`+condition+`}]}`)
	}

	for name, condition := range map[string]string{
		"an operator that does not exist":      `{"type":"cel","expr":"a == b"}`,
		"a step that is not in the pipeline":   `{"type":"step_status","step_ref":"gone","status":"completed"}`,
		"an operand that is not a list":        `{"type":"in","left":1,"right":2}`,
		"a pattern that is not a regular term": `{"type":"regex","left":"x","right":"("}`,
		"a text where a condition goes":        `"a && b"`,
		"a step status compared as a number":   `{"type":"gt","left":{"step_ref":"a"},"right":1}`,
	} {
		rec := define("bad-"+strings.ReplaceAll(name, " ", "-"), condition)
		assert.Contains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, rec.Code, "PIPE-032 "+name+": "+rec.Body.String())
		assert.Zero(t, api.count(t, `SELECT count(*) FROM pipelines WHERE project_id = $1 AND slug LIKE 'bad-%'`, project), "PIPE-032 "+name)
	}

	rec := define("good", `{"type":"step_status","step_ref":"a","status":"completed"}`)
	assert.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	id := jsonField(t, rec.Body.String(), "id")
	rec = api.internal(http.MethodPatch, "/v1/pipelines/"+id, project, `{"steps":[
		{"step_ref":"a","job_id":"`+job.ID+`"},
		{"step_ref":"b","job_id":"`+job.ID+`","depends_on":["a"],"condition":{"type":"cel","expr":"a"}}]}`)
	assert.Contains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, rec.Code, "PIPE-032 an update: "+rec.Body.String())
}
