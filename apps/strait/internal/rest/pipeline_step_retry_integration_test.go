//go:build integration

package rest

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

func TestPIPE097_NegativeStepRetryMaxAttemptsIsRefused(t *testing.T) {
	api := newReplayAPI(t)
	projectID := testutil.ID("step-retry-limit")
	job := testutil.MustCreateJob(t, t.Context(), api.admin, &testutil.JobOpts{ProjectID: &projectID})

	steps := func(retryMaxAttempts string) string {
		return `[{"step_ref":"only","job_id":"` + job.ID + `","retry_max_attempts":` + retryMaxAttempts + `}]`
	}
	create := func(slug, retryMaxAttempts string) (int, string) {
		rec := api.internal(http.MethodPost, "/v2/pipelines", projectID, `{"project_id":"`+projectID+
			`","name":"`+slug+`","slug":"`+slug+`","steps":`+steps(retryMaxAttempts)+`}`)
		return rec.Code, rec.Body.String()
	}

	code, body := create("zero", "0")
	require.Equal(t, http.StatusCreated, code, body)
	pipelineID := jsonField(t, body, "id")
	stored := func() int {
		return api.count(t, `SELECT count(*) FROM pipeline_versions WHERE jsonb_path_exists(definition, '$.steps[*].retry_max_attempts ? (@ < 0)')`) +
			api.count(t, `SELECT count(*) FROM pipelines WHERE project_id = $1`, projectID)
	}

	for _, tc := range []struct{ name, method, path, body string }{
		{
			name: "PIPE-097 a create with a negative limit is a 400", method: http.MethodPost, path: "/v2/pipelines",
			body: `{"project_id":"` + projectID + `","name":"neg","slug":"neg","steps":` + steps("-1") + `}`,
		},
		{
			name: "PIPE-097 an update with a negative limit is a 400", method: http.MethodPatch,
			path: "/v2/pipelines/" + pipelineID, body: `{"steps":` + steps("-1") + `}`,
		},
		{
			name: "PIPE-097 a dry run with a negative limit is a 400", method: http.MethodPost,
			path: "/v2/pipelines/" + pipelineID + "/dry-run", body: `{"steps":` + steps("-1") + `}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := api.internal(tc.method, tc.path, projectID, tc.body)

			require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), "retry_max_attempts must be")
			assert.Equal(t, 1, stored(), "nothing is written")
		})
	}
}

func TestPIPE203_StepRetryMaxAttemptsAboveTheRunBoundIsRefused(t *testing.T) {
	api := newReplayAPI(t)
	projectID := testutil.ID("step-retry-upper")
	job := testutil.MustCreateJob(t, t.Context(), api.admin, &testutil.JobOpts{ProjectID: &projectID})

	steps := func(retryMaxAttempts string) string {
		return `[{"step_ref":"only","job_id":"` + job.ID + `","retry_max_attempts":` + retryMaxAttempts + `}]`
	}
	rec := api.internal(http.MethodPost, "/v2/pipelines", projectID, `{"project_id":"`+projectID+
		`","name":"bound","slug":"bound","steps":`+steps("100")+`}`)
	require.Equal(t, http.StatusCreated, rec.Code, "PIPE-203 100, the bound of max_attempts, is kept: "+rec.Body.String())
	pipelineID := jsonField(t, rec.Body.String(), "id")

	for _, tc := range []struct{ name, method, path, body string }{
		{
			name: "PIPE-203 a create above the bound is a 400", method: http.MethodPost, path: "/v2/pipelines",
			body: `{"project_id":"` + projectID + `","name":"over","slug":"over","steps":` + steps("101") + `}`,
		},
		{
			name: "PIPE-203 an update above the bound is a 400", method: http.MethodPatch,
			path: "/v2/pipelines/" + pipelineID, body: `{"steps":` + steps("101") + `}`,
		},
		{
			name: "PIPE-203 a dry run above the bound is a 400", method: http.MethodPost,
			path: "/v2/pipelines/" + pipelineID + "/dry-run", body: `{"steps":` + steps("101") + `}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := api.internal(tc.method, tc.path, projectID, tc.body)

			require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), `retry_max_attempts must be \u003c= 100`)
			assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM pipelines WHERE project_id = $1`, projectID), "nothing is written")
			assert.Equal(t, 0, api.count(t, `SELECT count(*) FROM pipeline_versions WHERE jsonb_path_exists(definition, '$.steps[*].retry_max_attempts ? (@ > 100)')`))
		})
	}
}
