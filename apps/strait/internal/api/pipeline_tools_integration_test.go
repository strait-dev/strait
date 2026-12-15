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
	"strait/internal/store"
	"strait/internal/testutil"
)

// toolsPipeline is a pipeline of two steps in a project of its own.
func (a appRoleAPI) toolsPipeline(t *testing.T, name string) (projectID, pipelineID string) {
	t.Helper()
	ctx := context.Background()
	projectID = testutil.ID(name)
	require.NoError(t, a.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-" + name, Name: name}))
	job := testutil.MustCreateJob(t, ctx, a.admin, &testutil.JobOpts{ProjectID: &projectID})
	rec := a.internal(http.MethodPost, "/v1/pipelines", projectID, `{"project_id":"`+projectID+`","name":"Orders","slug":"orders","steps":[
		{"step_ref":"charge","job_id":"`+job.ID+`"},{"step_ref":"ship","job_id":"`+job.ID+`","depends_on":["charge"]}]}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	pipelineID = jsonField(t, rec.Body.String(), "id")
	require.NotEmpty(t, pipelineID)
	return projectID, pipelineID
}

// PIPE-172: a simulation is kept for 30 days and read only by its project. A share needs
// its token, shows no injected error, ends on time, and can be taken back.
func TestPipelineSimulationSaveAndShare_PIPE172(t *testing.T) {
	ctx := context.Background()
	api := newReplayAPI(t)
	project, pipeline := api.toolsPipeline(t, "simulations")
	other, otherPipeline := api.toolsPipeline(t, "simulations-other")
	simulations := "/v1/pipelines/" + pipeline + "/simulations"

	rec := api.internal(http.MethodPost, simulations, project,
		`{"mode":"failure_injection","payload":{"card":"payload-secret"},"failure_injection":{"charge":"injected-secret"}}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	assert.NotContains(t, rec.Body.String(), "payload-secret", "the payload is not kept")
	simulation := simulations + "/" + jsonField(t, rec.Body.String(), "id")

	rec = api.internal(http.MethodGet, simulation, project, "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), "injected-secret")
	for _, path := range []string{simulation, "/v1/pipelines/" + otherPipeline + "/simulations/" + jsonField(t, rec.Body.String(), "id")} {
		assert.Equal(t, http.StatusNotFound, api.internal(http.MethodGet, path, other, "").Code, "another project cannot read it")
	}
	assert.Equal(t, http.StatusNotFound, api.internal(http.MethodPost, simulation+"/share", other, `{}`).Code)
	assert.Equal(t, http.StatusUnprocessableEntity, api.internal(http.MethodPost, simulation+"/share", project, `{"expires_in_secs":2592001}`).Code)

	share := func() string {
		rec := api.internal(http.MethodPost, simulation+"/share", project, `{"expires_in_secs":3600}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		token := jsonField(t, rec.Body.String(), "token")
		require.GreaterOrEqual(t, len(token), 52)
		return token
	}
	shared := func(token, projectID string) *httptest.ResponseRecorder {
		return api.internal(http.MethodPost, "/v1/pipeline-simulations/shared", projectID, `{"token":"`+token+`"}`)
	}
	read := func(token, projectID string) int { return shared(token, projectID).Code }

	first := share()
	rec = shared(first, project)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), "ship")
	for _, hidden := range []string{"injected-secret", "job_id", "cost"} {
		assert.NotContains(t, rec.Body.String(), hidden)
	}
	assert.Equal(t, http.StatusNotFound, read(first, other), "the share is bound to its project")
	assert.Equal(t, http.StatusNotFound, read(first+"A", project))
	assert.Zero(t, api.count(t, `SELECT count(*) FROM pipeline_simulations s WHERE s::text LIKE '%' || $1 || '%'`, first), "only the hash is stored")

	second := share()
	assert.Equal(t, http.StatusNotFound, read(first, project), "a new share replaces the old one")
	_, err := api.db.Pool.Exec(ctx, `UPDATE pipeline_simulations SET share_expires_at = now() - interval '1 second'`)
	require.NoError(t, err)
	assert.Equal(t, http.StatusNotFound, read(second, project), "a share ends on time")

	third := share()
	require.Equal(t, http.StatusNoContent, api.internal(http.MethodDelete, simulation+"/share", project, "").Code)
	assert.Equal(t, http.StatusNotFound, read(third, project), "a share can be taken back")

	fourth := share()
	_, err = api.db.Pool.Exec(ctx, `UPDATE pipeline_simulations SET created_at = now() - interval '30 days'`)
	require.NoError(t, err)
	assert.Equal(t, http.StatusNotFound, api.internal(http.MethodGet, simulation, project, "").Code)
	assert.Equal(t, http.StatusNotFound, read(fourth, project))
	_, err = api.admin.SweepExpiredKeys(ctx, store.NewSystemScope("key_sweep"))
	require.NoError(t, err)
	assert.Zero(t, api.count(t, `SELECT count(*) FROM pipeline_simulations`))
}

// PIPE-179, PIPE-181, PIPE-182: a suite runs the caller's live pipelines in memory,
// starts nothing, and answers JSON or JUnit.
func TestPipelineTestSuiteRoute_PIPE179_PIPE181_PIPE182(t *testing.T) {
	api := newReplayAPI(t)
	project, _ := api.toolsPipeline(t, "suites")
	other := testutil.ID("suites-other")
	require.NoError(t, api.admin.CreateProject(context.Background(), &domain.Project{ID: other, OrgID: "org-suites-other", Name: "other"}))
	suite := `{"name":"orders","tests":[
		{"name":"ships","pipeline":"orders","assertions":[{"step":"ship","status":"completed"},{"pipeline_status":"completed"}]},
		{"name":"declined","pipeline":"orders","mocks":{"charge":{"status_code":402}},"assertions":[{"pipeline_status":"completed"}]}]}`

	rec := api.internal(http.MethodPost, "/v1/pipeline-test-suites/run", project, suite)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var result struct {
		Passed          bool
		Tests, Failures int
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
	assert.Equal(t, 2, result.Tests)
	assert.Equal(t, 1, result.Failures)
	assert.False(t, result.Passed)

	rec = api.internal(http.MethodPost, "/v1/pipeline-test-suites/run?format=junit&filter=declined", project, suite)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Header().Get("Content-Type"), "application/xml")
	assert.Contains(t, rec.Body.String(), `tests="1"`)
	assert.Contains(t, rec.Body.String(), `<failure`)
	assert.NotContains(t, rec.Body.String(), "ships")

	rec = api.internal(http.MethodPost, "/v1/pipeline-test-suites/run", other, suite)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), `"failures":2`, "a pipeline of another project does not exist")

	assert.Zero(t, api.count(t, `SELECT count(*) FROM runs`), "a suite starts nothing")
	assert.Equal(t, http.StatusBadRequest, api.internal(http.MethodPost, "/v1/pipeline-test-suites/run", project, `{"tests":[]}`).Code)
}

// PIPE-172, PIPE-179: a key bound to one environment reaches no simulation, share or suite of a pipeline of another.
func TestPipelineToolsStayInTheEnvironmentOfTheKey(t *testing.T) {
	p := newBoundProject(t, "tools-environment")
	job := p.send(t, http.MethodPost, "/v1/jobs", p.aa, map[string]any{
		"project_id": p.id, "environment_id": p.aaID, "name": "charge", "slug": "charge", "endpoint_url": "https://example.com/run",
	}, http.StatusCreated)
	pipeline := p.send(t, http.MethodPost, "/v1/pipelines", p.aa, map[string]any{
		"project_id": p.id, "name": "Orders", "slug": "orders", "steps": []map[string]any{{"step_ref": "charge", "job_id": job}},
	}, http.StatusCreated)
	run := map[string]any{"mode": "dry_run", "payload": map[string]any{"n": 1}}
	simulations := "/v1/pipelines/" + pipeline + "/simulations"
	simulation := simulations + "/" + p.send(t, http.MethodPost, simulations, p.aa, run, http.StatusCreated)
	share := p.bearer(http.MethodPost, simulation+"/share", p.aa, `{}`)
	require.Equal(t, http.StatusCreated, share.Code, share.Body.String())
	token := map[string]any{"token": jsonField(t, share.Body.String(), "token")}

	for _, c := range []struct{ method, path string }{
		{http.MethodPost, "/v1/pipelines/" + pipeline + "/simulate"},
		{http.MethodPost, simulations},
		{http.MethodGet, simulation},
		{http.MethodPost, simulation + "/share"},
		{http.MethodDelete, simulation + "/share"},
	} {
		var body any
		if c.method == http.MethodPost {
			body = run
			if c.path == simulation+"/share" {
				body = map[string]any{}
			}
		}
		p.send(t, c.method, c.path, p.bb, body, http.StatusNotFound)
	}
	p.send(t, http.MethodPost, "/v1/pipeline-simulations/shared", p.bb, token, http.StatusNotFound)
	p.send(t, http.MethodPost, "/v1/pipeline-simulations/shared", p.aa, token, http.StatusOK)
	p.send(t, http.MethodGet, simulation, p.aa, nil, http.StatusOK)

	suite := `{"name":"orders","tests":[{"name":"charges","pipeline":"orders","assertions":[{"pipeline_status":"completed"}]}]}`
	for key, want := range map[string]string{p.aa: `"failures":0`, p.bb: `"failures":1`} {
		rec := p.bearer(http.MethodPost, "/v1/pipeline-test-suites/run", key, suite)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), want)
	}
}
