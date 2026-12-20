//go:build integration

package rest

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

// A key bound to one environment reads only the steps of a pipeline run that ran in it. The undo plan of the run has the
// output of each step, so it must leave out the same steps as the list of the steps does.
func TestSecurityP7_TheUndoPlanHidesTheStepsOfAnotherEnvironment(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)
	p := newRoleProject(t, api, "undo-reach", "owners")
	scope := testutil.AccessProjectScope(p.id)
	production := &domain.Environment{ProjectID: p.id, Name: "sales", Slug: "sales"}
	staging := &domain.Environment{ProjectID: p.id, Name: "trial", Slug: "trial"}
	require.NoError(t, api.admin.CreateEnvironment(ctx, scope, production))
	require.NoError(t, api.admin.CreateEnvironment(ctx, scope, staging))

	body, err := json.Marshal(map[string]any{
		"name": "key", "expires_in_days": 1, "environment_id": staging.ID,
		"scopes": []string{domain.PermissionRunsRead, domain.PermissionPipelinesRead, domain.PermissionPipelinesWrite},
	})
	require.NoError(t, err)
	made := api.internal(http.MethodPost, "/v2/api-keys", p.id, string(body))
	require.Equal(t, http.StatusCreated, made.Code, made.Body.String())
	var key CreateAPIKeyResponse
	require.NoError(t, json.Unmarshal(made.Body.Bytes(), &key))

	job, undo := testutil.BuildJob(&testutil.JobOpts{ProjectID: &p.id}), testutil.BuildJob(&testutil.JobOpts{ProjectID: &p.id})
	job.EnvironmentID, undo.EnvironmentID = staging.ID, staging.ID
	require.NoError(t, api.admin.CreateJob(ctx, job))
	require.NoError(t, api.admin.CreateJob(ctx, undo))
	body, err = json.Marshal(map[string]any{
		"project_id": p.id, "name": "charge", "slug": "charge",
		"steps": []map[string]any{{"step_ref": "pay", "job_id": job.ID, "undo_job_id": undo.ID}},
	})
	require.NoError(t, err)
	created := api.bearer(http.MethodPost, "/v2/pipelines", key.Key, string(body))
	require.Equal(t, http.StatusCreated, created.Code, created.Body.String())
	var pipeline struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal(created.Body.Bytes(), &pipeline))

	// The job of the step moves to production, where the step then runs.
	_, err = api.db.Pool.Exec(ctx, `UPDATE jobs SET environment_id = $2 WHERE id = $1`, job.ID, production.ID)
	require.NoError(t, err)
	job.EnvironmentID = production.ID
	completed := domain.RunStateCompleted
	jobRun := testutil.MustCreateRun(t, ctx, api.admin, job, &testutil.RunOpts{Status: &completed})
	_, err = api.db.Pool.Exec(ctx, `UPDATE runs SET environment_id = $2 WHERE id = $1`, jobRun.ID, production.ID)
	require.NoError(t, err)
	run := &domain.PipelineRun{
		ID: domain.NewIDString(), PipelineID: pipeline.ID, PipelineVersion: 1, ProjectID: p.id, EnvironmentID: staging.ID,
		Status: domain.WfStatusFailed, FailureReason: domain.FailureReasonJobError, TriggeredBy: domain.TriggerManual,
	}
	require.NoError(t, api.admin.CreatePipelineRun(ctx, run))
	steps, err := api.admin.ListStepsByPipelineVersionScoped(ctx, scope, pipeline.ID, 1)
	require.NoError(t, err)
	require.Len(t, steps, 1)
	ref, done := "pay", domain.StepCompleted
	testutil.MustCreatePipelineStepRun(t, ctx, api.admin, run.ID, steps[0].ID, &testutil.PipelineStepRunOpts{
		StepRef: &ref, JobRunID: &jobRun.ID, Status: &done, Output: json.RawMessage(`{"card":"production-only"}`),
	})

	list := api.bearer(http.MethodGet, "/v2/runs/"+run.ID+"/steps", key.Key, "")
	require.Equal(t, http.StatusOK, list.Code, list.Body.String())
	require.NotContains(t, list.Body.String(), "production-only", "the list of the steps hides the step")

	plan := api.bearer(http.MethodGet, "/v2/runs/"+run.ID+"/undo-plan", key.Key, "")
	assert.NotContains(t, plan.Body.String(), "production-only", "the undo plan shows the output of a production step: %d", plan.Code)
}
