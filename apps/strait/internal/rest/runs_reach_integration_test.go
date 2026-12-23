//go:build integration

package rest

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestRunsReach_REST567 sends every route of a run as a key of one environment, for a run of each kind in another
// environment. Each answers as for a run that does not exist. The walks of DBG-007 and DBG-031 hold the same for a run
// of another project and for a hidden one.
func TestRunsReach_REST567(t *testing.T) {
	h := newHiddenRuns(t)
	elsewhere := &domain.Environment{Name: "elsewhere", Slug: "elsewhere"}
	require.NoError(t, h.api.admin.CreateEnvironment(t.Context(), testProjectScope(t, h.mine), elsewhere))
	_, err := h.api.db.Pool.Exec(t.Context(), `UPDATE runs SET environment_id = $2 WHERE project_id = $1`, h.mine, h.own["env"])
	require.NoError(t, err)
	const scopes = `["runs:read","runs:write","dead-letters:read","dead-letters:replay","dead-letters:purge","jobs:read","jobs:trigger","pipelines:read","pipelines:trigger","workflows:read","workflows:trigger"]`
	outside, inside := h.apiKey(t, scopes, elsewhere.ID), h.apiKey(t, scopes, h.own["env"])

	runs := map[string]string{"job": h.own["run"], "pipeline": h.own["pipelineRun"], "workflow": h.own["workflowRun"]}
	for kind, id := range runs {
		rec := h.read(inside, http.MethodGet, "/v2/runs/"+id, "")
		require.Equal(t, http.StatusOK, rec.Code, "a key of the environment reads the %s run: %s", kind, rec.Body)
	}
	row := func(id string) (state string) {
		require.NoError(t, h.api.db.Pool.QueryRow(t.Context(), `SELECT r::text FROM runs r WHERE id = $1`, id).Scan(&state))
		return state
	}

	walked := 0
	for _, route := range h.routes(t) {
		if !strings.HasPrefix(route.pattern, "/v2/runs/{run_id}") && !strings.HasPrefix(route.pattern, "/v2/dead-letters/{run_id}") {
			continue
		}
		walked++
		body, query := h.body(route.method, route.pattern), h.query(route.pattern)
		path := func(id string) string {
			return strings.NewReplacer("{run_id}", id, "{step_ref}", h.own["stepRef"], "{value_id}", h.own["value"]).Replace(route.pattern) + query
		}
		missing := h.read(outside, route.method, path(h.missing), body)
		assert.Equal(t, http.StatusNotFound, missing.Code, "%s: %s", route, missing.Body)
		for kind, id := range runs {
			before := row(id)
			got := h.read(outside, route.method, path(id), body)
			assert.Equal(t, h.answer(missing, h.missing), h.answer(got, id), "%s tells of the %s run of another environment", route, kind)
			assert.Equal(t, before, row(id), "%s changed the %s run", route, kind)
		}
	}
	assert.Greater(t, walked, 25, "the walk finds the routes of a run")
}
