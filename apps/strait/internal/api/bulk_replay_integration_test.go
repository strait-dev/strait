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

type bulkReplayAnswer struct {
	Results []struct {
		OriginalRunID string `json:"original_run_id"`
		NewRunID      string `json:"new_run_id"`
		Status        string `json:"status"`
		Error         string `json:"error"`
	} `json:"results"`
	Replayed int `json:"replayed"`
}

// replay sends ids to a bulk replay route and checks that no item error carries
// what the database said.
func (a appRoleAPI) replay(t *testing.T, path, projectID, field string, ids ...string) bulkReplayAnswer {
	t.Helper()
	body, err := json.Marshal(map[string][]string{field: ids})
	require.NoError(t, err)
	rec := a.internal(http.MethodPost, path, projectID, string(body))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var answer bulkReplayAnswer
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer), rec.Body.String())
	require.Len(t, answer.Results, len(ids))
	for _, result := range answer.Results {
		for _, leak := range []string{"SQLSTATE", "constraint", "ERROR:", "no room"} {
			assert.NotContains(t, result.Error, leak)
		}
	}
	return answer
}

func TestBulkReplayKeepsTheItemsThatReplay(t *testing.T) {
	ctx := context.Background()
	api := newDispatchAPI(t)

	projectID := testutil.ID("bulk-replay")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-bulk-replay", Name: "replay"}))
	failed := domain.RunStateFailed
	replaysOf := func(t *testing.T, runID string) int {
		t.Helper()
		return api.count(t, `SELECT count(*) FROM runs WHERE replay_of_run_id = $1`, runID)
	}

	for _, tc := range []struct{ name, condition, message string }{
		{"REST-244 a replay refused as a duplicate", "unique_violation", "a resource with the same unique value already exists"},
		{"REST-244 a replay the server cannot make", "check_violation", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broken := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
			healthy := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
			brokenRun := testutil.MustCreateRun(t, ctx, api.admin, broken, &testutil.RunOpts{Status: &failed})
			healthyRun := testutil.MustCreateRun(t, ctx, api.admin, healthy, &testutil.RunOpts{Status: &failed})
			api.refuseRunsOf(t, broken.ID, tc.condition)

			answer := api.replay(t, "/v1/runs/bulk-replay", projectID, "run_ids", brokenRun.ID, healthyRun.ID)

			assert.Equal(t, 1, answer.Replayed)
			assert.Equal(t, "failed", answer.Results[0].Status)
			if tc.message != "" {
				assert.Equal(t, tc.message, answer.Results[0].Error)
			} else {
				assert.Regexp(t, `^internal error \(request id .+\)$`, answer.Results[0].Error)
			}
			assert.Equal(t, "replayed", answer.Results[1].Status)
			assert.Zero(t, replaysOf(t, brokenRun.ID))
			assert.Equal(t, 1, replaysOf(t, healthyRun.ID))
		})
	}

	// startAndCancel creates a pipeline of one step, starts a run of it and
	// cancels that run.
	startAndCancel := func(t *testing.T, slug, step string) (pipelineID, runID string) {
		t.Helper()
		rec := api.internal(http.MethodPost, "/v1/pipelines", projectID, `{"project_id":"`+projectID+
			`","name":"`+slug+`","slug":"`+slug+`","steps":[`+step+`]}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		pipelineID = jsonField(t, rec.Body.String(), "id")
		rec = api.internal(http.MethodPost, "/v1/pipelines/"+pipelineID+"/trigger", projectID, `{"project_id":"`+projectID+`"}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		runID = jsonField(t, rec.Body.String(), "id")
		rec = api.internal(http.MethodDelete, "/v1/pipeline-runs/"+runID, projectID, "")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		return pipelineID, runID
	}
	runsOfPipeline := func(t *testing.T, pipelineID string) int {
		t.Helper()
		return api.count(t, `SELECT count(*) FROM runs WHERE kind = 'pipeline' AND definition_id = $1`, pipelineID)
	}
	jobStep := func(jobID string) string {
		return `{"step_ref":"work","step_type":"job","job_id":"` + jobID + `"}`
	}

	t.Run("REST-245 a replay waits on an event key that other runs waited on", func(t *testing.T) {
		job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
		waiter, waiterRun := startAndCancel(t, "replay-waiter",
			`{"step_ref":"wait","step_type":"wait_for_event","event_key":"order-paid"}`)
		worker, workerRun := startAndCancel(t, "replay-worker", jobStep(job.ID))

		answer := api.replay(t, "/v1/pipeline-runs/bulk-replay", projectID, "pipeline_run_ids", waiterRun, workerRun)

		assert.Equal(t, "replayed", answer.Results[0].Status, answer.Results[0].Error)
		assert.Equal(t, "replayed", answer.Results[1].Status, answer.Results[1].Error)
		assert.Equal(t, 2, answer.Replayed)
		assert.Equal(t, 2, runsOfPipeline(t, waiter))
		assert.Equal(t, 2, runsOfPipeline(t, worker))
		assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM run_waits WHERE pipeline_run_id = $1 AND status = 'waiting'`, answer.Results[0].NewRunID))
	})

	for _, tc := range []struct{ name, condition string }{
		{"REST-246 a pipeline step run refused as a duplicate", "unique_violation"},
		{"REST-246 a pipeline step run the server cannot make", "check_violation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broken := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
			healthy := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
			brokenPipeline, brokenRun := startAndCancel(t, "broken-"+tc.condition, jobStep(broken.ID))
			healthyPipeline, healthyRun := startAndCancel(t, "healthy-"+tc.condition, jobStep(healthy.ID))
			api.refuseRunsOf(t, broken.ID, tc.condition)

			answer := api.replay(t, "/v1/pipeline-runs/bulk-replay", projectID, "pipeline_run_ids", brokenRun, healthyRun)

			assert.Equal(t, "failed", answer.Results[0].Status)
			assert.Equal(t, "replayed", answer.Results[1].Status, answer.Results[1].Error)
			assert.Equal(t, 1, runsOfPipeline(t, brokenPipeline))
			assert.Equal(t, 2, runsOfPipeline(t, healthyPipeline))
		})
	}

	t.Run("REST-247 a run that has not ended cannot be replayed", func(t *testing.T) {
		job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
		rec := api.internal(http.MethodPost, "/v1/pipelines", projectID, `{"project_id":"`+projectID+
			`","name":"running","slug":"running","steps":[`+jobStep(job.ID)+`]}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		rec = api.internal(http.MethodPost, "/v1/pipelines/"+jsonField(t, rec.Body.String(), "id")+"/trigger", projectID, `{"project_id":"`+projectID+`"}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())

		answer := api.replay(t, "/v1/pipeline-runs/bulk-replay", projectID, "pipeline_run_ids", jsonField(t, rec.Body.String(), "id"))

		assert.Equal(t, "can only retry a pipeline run in terminal state", answer.Results[0].Error)
	})

	t.Run("REST-248 a malformed or empty id in a list is refused before anything runs", func(t *testing.T) {
		job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
		run := testutil.MustCreateRun(t, ctx, api.admin, job, &testutil.RunOpts{Status: &failed})
		pipelineID, pipelineRun := startAndCancel(t, "replay-malformed", jobStep(job.ID))

		for _, route := range []struct{ path, field, good string }{
			{"/v1/runs/bulk-replay", "run_ids", run.ID},
			{"/v1/runs/bulk-cancel", "run_ids", run.ID},
			{"/v1/runs/bulk-dlq-replay", "run_ids", run.ID},
			{"/v1/pipeline-runs/bulk-replay", "pipeline_run_ids", pipelineRun},
			{"/v1/pipeline-runs/bulk-cancel", "pipeline_run_ids", pipelineRun},
			{"/v1/jobs/batch-enable", "ids", job.ID},
			{"/v1/jobs/batch-disable", "ids", job.ID},
		} {
			for _, bad := range []string{"", "not-a-uuid"} {
				body, err := json.Marshal(map[string][]string{route.field: {route.good, bad}})
				require.NoError(t, err)

				rec := api.internal(http.MethodPost, route.path, projectID, string(body))

				if assert.Equal(t, http.StatusBadRequest, rec.Code, "%s with %q: %s", route.path, bad, rec.Body.String()) {
					assert.Equal(t, "invalid id: ids are UUIDs", decodeAPIError(t, rec).Message, route.path)
				}
			}
		}
		assert.Zero(t, replaysOf(t, run.ID))
		assert.Equal(t, 1, runsOfPipeline(t, pipelineID))
		assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM jobs WHERE id = $1 AND enabled`, job.ID))
	})

	t.Run("REST-249 duplicate and missing ids keep their slots and replay each duplicate", func(t *testing.T) {
		job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
		pipelineID, pipelineRun := startAndCancel(t, "replay-duplicate", jobStep(job.ID))
		missing := testutil.ID("missing-pipeline-run")

		answer := api.replay(t, "/v1/pipeline-runs/bulk-replay", projectID, "pipeline_run_ids",
			pipelineRun, missing, pipelineRun)

		require.Len(t, answer.Results, 3)
		assert.Equal(t, pipelineRun, answer.Results[0].OriginalRunID)
		assert.Equal(t, "replayed", answer.Results[0].Status, answer.Results[0].Error)
		assert.Equal(t, missing, answer.Results[1].OriginalRunID)
		assert.Equal(t, "failed", answer.Results[1].Status)
		assert.Equal(t, "pipeline run not found", answer.Results[1].Error)
		assert.Equal(t, pipelineRun, answer.Results[2].OriginalRunID)
		assert.Equal(t, "replayed", answer.Results[2].Status, answer.Results[2].Error)
		assert.Equal(t, 2, answer.Replayed)
		assert.Equal(t, 3, runsOfPipeline(t, pipelineID))
	})

	t.Run("REST-250 duplicate replays of one limited pipeline take only the places it has", func(t *testing.T) {
		job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
		rec := api.internal(http.MethodPost, "/v1/pipelines", projectID, `{"project_id":"`+projectID+
			`","name":"limited","slug":"limited","max_concurrent_runs":1,"steps":[`+jobStep(job.ID)+`]}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		pipelineID := jsonField(t, rec.Body.String(), "id")
		runIDs := make([]string, 0, 2)
		for range 2 {
			rec = api.internal(http.MethodPost, "/v1/pipelines/"+pipelineID+"/trigger", projectID, `{"project_id":"`+projectID+`"}`)
			require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
			runID := jsonField(t, rec.Body.String(), "id")
			rec = api.internal(http.MethodDelete, "/v1/pipeline-runs/"+runID, projectID, "")
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			runIDs = append(runIDs, runID)
		}

		answer := api.replay(t, "/v1/pipeline-runs/bulk-replay", projectID, "pipeline_run_ids", runIDs...)

		require.Len(t, answer.Results, 2)
		assert.Equal(t, "replayed", answer.Results[0].Status, answer.Results[0].Error)
		assert.Equal(t, "failed", answer.Results[1].Status)
		assert.Equal(t, "pipeline is at max_concurrent_runs", answer.Results[1].Error)
		assert.Equal(t, 1, answer.Replayed)
		assert.Equal(t, 3, runsOfPipeline(t, pipelineID))
	})
}
