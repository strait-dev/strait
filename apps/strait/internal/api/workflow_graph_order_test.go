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
)

// TestWorkflowGraphRoutes_PIPE212 pins what the plan, simulate and graph routes say about a
// definition. Plan and simulate list the smallest ready step ref next.
func TestWorkflowGraphRoutes_PIPE212(t *testing.T) {
	t.Parallel()

	steps := []domain.WorkflowStep{
		{StepRef: "c"},
		{StepRef: "a"},
		{StepRef: "d", DependsOn: []string{"a", "a"}},
		{StepRef: "b", DependsOn: []string{"c"}},
	}
	ms := &APIStoreMock{
		GetWorkflowFunc: func(_ context.Context, id string) (*domain.Workflow, error) {
			return &domain.Workflow{ID: id, ProjectID: "proj-1", Version: 1}, nil
		},
		ListStepsByWorkflowFunc: func(context.Context, string) ([]domain.WorkflowStep, error) { return steps, nil },
		ListStepsByWorkflowVersionFunc: func(context.Context, string, int) ([]domain.WorkflowStep, error) {
			return steps, nil
		},
	}
	srv := newWorkflowTestServer(t, ms, &mockQueue{}, nil, nil)

	answer := func(method, path, body string) map[string]any {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(method, path, body))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var out map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
		return out
	}

	plan := answer(http.MethodPost, "/v1/workflows/wf-1/plan", `{}`)
	assert.Equal(t, []any{"a", "c"}, plan["roots"])
	assert.Equal(t, []any{"a", "c", "b", "d"}, plan["topological_order"])

	simulated := answer(http.MethodPost, "/v1/workflows/wf-1/simulate", `{}`)
	assert.Equal(t, []any{"a", "c", "b", "d"}, simulated["predicted_order"])

	graph := answer(http.MethodGet, "/v1/workflows/wf-1/graph", "")
	assert.Equal(t, []any{"a", "c"}, graph["roots"])
	assert.Equal(t, map[string]any{
		"a": []any{"d", "d"},
		"b": []any{},
		"c": []any{"b"},
		"d": []any{},
	}, graph["adjacency"])

	dot := answer(http.MethodGet, "/v1/workflows/wf-1/graph?format=dot", "")
	assert.Equal(t, "digraph workflow {\n  \"a\" -> \"d\";\n  \"a\" -> \"d\";\n  \"b\";\n  \"c\" -> \"b\";\n  \"d\";\n}\n", dot["dot"])

	steps = []domain.WorkflowStep{{StepRef: "z", DependsOn: []string{"y"}}, {StepRef: "y", DependsOn: []string{"z"}}}
	simulated = answer(http.MethodPost, "/v1/workflows/wf-1/simulate", `{}`)
	assert.Equal(t, []any{"z", "y"}, simulated["predicted_order"], "a definition with a cycle keeps its own order")

	steps = []domain.WorkflowStep{{StepRef: "z", DependsOn: []string{"gone"}}, {StepRef: "a"}}
	simulated = answer(http.MethodPost, "/v1/workflows/wf-1/simulate", `{}`)
	assert.Equal(t, []any{"z", "a"}, simulated["predicted_order"], "so does one with an unknown dependency")

	steps = nil
	simulated = answer(http.MethodPost, "/v1/workflows/wf-1/simulate", `{}`)
	assert.Equal(t, []any{}, simulated["predicted_order"])

	cycle := `{"steps":[{"step_ref":"x","job_id":"j","depends_on":["y"]},{"step_ref":"y","job_id":"j","depends_on":["x"]}]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/workflows/wf-1/dry-run", cycle))
	assert.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), "workflow has circular dependencies")
}
