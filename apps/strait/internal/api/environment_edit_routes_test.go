package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// envEditRoute is one route that changes a job, a pipeline, or a run. status is the run state it can act in.
type envEditRoute struct {
	name, method, path, body string
	status                   domain.PipelineRunStatus
	row                      string
}

// newEnvEditFixture extends the start fixture with what the editing routes read
// and write. Job and pipeline slugs equal their ids. job-chained is a staging
// job that already chains to job-prod.
func newEnvEditFixture(t *testing.T, environmentID string, status domain.PipelineRunStatus) *envStartFixture {
	t.Helper()
	f := newEnvStartFixture(t, environmentID)
	ms := f.store
	ms.GetAPIKeyByHashFunc = func(context.Context, string) (*domain.APIKey, error) {
		key := eventEnvKey(f.rawKey, environmentID)
		key.Scopes = []string{domain.ScopeJobsWrite, domain.ScopePipelinesWrite}
		return key, nil
	}

	jobs := map[string]domain.Job{
		"job-staging": {EnvironmentID: "env-staging"},
		"job-prod":    {EnvironmentID: "env-prod"},
		"job-chained": {EnvironmentID: "env-staging", OnCompleteTriggerJob: "job-prod"},
	}
	getJob := func(id string) (*domain.Job, error) {
		job, ok := jobs[id]
		if !ok {
			return nil, store.ErrJobNotFound
		}
		job.ID, job.Slug, job.Name, job.ProjectID, job.Enabled = id, id, id, "proj-1", true
		job.EndpointURL, job.ExecutionMode = "https://example.com/hook", domain.ExecutionModeHTTP
		job.MaxAttempts, job.TimeoutSecs = 3, 60
		return &job, nil
	}
	ms.GetJobFunc = func(_ context.Context, id string) (*domain.Job, error) { return getJob(id) }
	ms.GetJobBySlugFunc = func(_ context.Context, _ store.TenantScope, slug string) (*domain.Job, error) { return getJob(slug) }
	getPipeline := ms.GetPipelineFunc
	ms.GetPipelineBySlugFunc = func(ctx context.Context, _, slug string) (*domain.Pipeline, error) { return getPipeline(ctx, slug) }
	ms.CreateJobFunc = func(_ context.Context, job *domain.Job) error {
		job.ID = "new-job"
		f.record("create job " + job.Slug)
		return nil
	}
	ms.UpdateJobFunc = func(_ context.Context, _ store.TenantScope, job *domain.Job) error {
		f.record("update job " + job.ID)
		return nil
	}

	ms.GetActiveCanaryDeploymentFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.CanaryDeployment, error) {
		if id != "wf-staging" && id != "wf-prod" {
			return nil, domain.ErrCanaryNotFound
		}
		return &domain.CanaryDeployment{PipelineID: id, SourceVersion: 1, TargetVersion: 2, Status: "active"}, nil
	}
	ms.ListStepsByPipelineFunc = func(context.Context, string) ([]domain.PipelineStep, error) {
		return []domain.PipelineStep{{StepRef: "run", JobID: "job-staging"}}, nil
	}
	ms.CreatePipelineFunc = func(_ context.Context, wf *domain.Pipeline) error {
		wf.ID = "new-pipeline"
		f.record("create pipeline " + wf.Slug)
		return nil
	}
	ms.UpdatePipelineFunc = func(_ context.Context, wf *domain.Pipeline) error {
		f.record("update pipeline " + wf.ID)
		return nil
	}
	ms.DeletePipelineFunc = func(_ context.Context, id string) error {
		f.record("delete pipeline " + id)
		return nil
	}
	ms.CreateCanaryDeploymentFunc = func(_ context.Context, canary *domain.CanaryDeployment) error {
		f.record("canary " + canary.PipelineID)
		return nil
	}
	ms.UpdateCanaryDeploymentTrafficFunc = func(_ context.Context, _ store.ProjectScope, id string, _ int) error {
		f.record("canary traffic " + id)
		return nil
	}
	ms.CompleteCanaryDeploymentFunc = func(_ context.Context, _ store.ProjectScope, id, status string) error {
		f.record("canary " + status + " " + id)
		return nil
	}

	getRun := ms.GetPipelineRunFunc
	ms.GetPipelineRunFunc = func(ctx context.Context, id string) (*domain.PipelineRun, error) {
		run, err := getRun(ctx, id)
		if err != nil {
			return nil, err
		}
		run.Status = status
		return run, nil
	}
	ms.GetStepRunByPipelineRunAndRefFunc = func(_ context.Context, runID, ref string) (*domain.PipelineStepRun, error) {
		return &domain.PipelineStepRun{ID: "sr-" + runID, PipelineRunID: runID, StepRef: ref, Status: domain.StepCompleted}, nil
	}
	f.engine.endRunsFn = func(_ context.Context, _ store.ProjectScope, ids []string, _ domain.PipelineRunEnd) ([]string, error) {
		for _, id := range ids {
			f.record("cancel " + id)
		}
		return ids, nil
	}

	f.engine.approveStepFn = func(_ context.Context, id, _, _ string) error {
		f.record("approve " + id)
		return nil
	}
	f.engine.skipStepFn = func(_ context.Context, id, _, _ string) error {
		f.record("skip " + id)
		return nil
	}
	f.engine.forceCompleteStepFn = func(_ context.Context, id, _ string, _ json.RawMessage) error {
		f.record("force-complete " + id)
		return nil
	}
	return f
}

func (f *envStartFixture) send(route envEditRoute) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), route.method, route.path, strings.NewReader(route.body))
	req.Header.Set("Authorization", "Bearer "+f.rawKey)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	f.srv.ServeHTTP(w, req)
	return w
}

func envProgressRoutes(runID string) []envEditRoute {
	base := "/v1/pipeline-runs/" + runID
	step := base + "/steps/run/"
	return []envEditRoute{
		{"approve a step of " + runID, http.MethodPost, step + "approve", `{}`, domain.WfStatusRunning, ""},
		{"skip a step of " + runID, http.MethodPost, step + "skip", `{"reason":"test"}`, domain.WfStatusRunning, ""},
		{"force-complete a step of " + runID, http.MethodPost, step + "force-complete", `{}`, domain.WfStatusRunning, ""},
		{"resume " + runID, http.MethodPost, base + "/resume", "", domain.WfStatusPaused, ""},
		{"pause " + runID, http.MethodPost, base + "/pause", "", domain.WfStatusRunning, ""},
		{"cancel " + runID, http.MethodDelete, base, "", domain.WfStatusRunning, ""},
	}
}

func envPipelineRoutes(pipelineID string) []envEditRoute {
	base := "/v1/pipelines/" + pipelineID
	return []envEditRoute{
		{name: "edit " + pipelineID, method: http.MethodPatch, path: base, body: `{"description":"edited"}`},
		{name: "delete " + pipelineID, method: http.MethodDelete, path: base},
		{name: "clone " + pipelineID, method: http.MethodPost, path: base + "/clone", body: `{}`},
		{name: "move canary traffic of " + pipelineID, method: http.MethodPatch, path: base + "/canary", body: `{"traffic_pct":50}`},
		{name: "roll back the canary of " + pipelineID, method: http.MethodPost, path: base + "/canary/rollback"},
		envCanaryCreate(pipelineID, 1, 2),
	}
}

func envCanaryCreate(pipelineID string, source, target int) envEditRoute {
	body, err := json.Marshal(map[string]any{
		"pipeline_id": pipelineID, "source_version": source, "target_version": target, "traffic_pct": 10,
	})
	if err != nil {
		panic(err)
	}
	return envEditRoute{
		name: "create a canary on " + pipelineID, method: http.MethodPost, path: "/v1/canary-deployments", body: string(body),
	}
}

func envPipelineCreate(name, steps string) envEditRoute {
	return envEditRoute{
		name: "create a pipeline that " + name, method: http.MethodPost, path: "/v1/pipelines",
		body: `{"project_id":"proj-1","name":"new","slug":"new","steps":[` + steps + `]}`,
	}
}

func envPipelineSteps(pipelineID, name, steps string) envEditRoute {
	return envEditRoute{
		name: "edit " + pipelineID + " so that it " + name, method: http.MethodPatch,
		path: "/v1/pipelines/" + pipelineID, body: `{"steps":[` + steps + `]}`,
	}
}

func envJobCreate(name, chain string) envEditRoute {
	return envEditRoute{
		name: "create a job that " + name, method: http.MethodPost, path: "/v1/jobs/",
		body: `{"project_id":"proj-1","name":"new","slug":"new","environment_id":"env-staging",` +
			`"endpoint_url":"https://example.com/hook",` + chain + `}`,
	}
}

func envJobUpdate(jobID, name, body string) envEditRoute {
	return envEditRoute{name: name, method: http.MethodPatch, path: "/v1/jobs/" + jobID, body: body}
}

const (
	envStagingStep  = `{"step_ref":"run","job_id":"job-staging"}`
	envProdStep     = `{"step_ref":"run","job_id":"job-prod"}`
	envApprovalStep = `{"step_ref":"run","step_type":"approval","approval_approvers":["user-1"]}`
	envProdSubStep  = `{"step_ref":"run","step_type":"sub_pipeline","sub_pipeline_id":"wf-prod"}`
)

func TestEnvironmentKeyEditRoutes(t *testing.T) {
	t.Parallel()

	refused := slices.Concat(
		envEditRows("ACC-157", envProgressRoutes("run-prod")...),
		envEditRows("ACC-157", envProgressRoutes("run-old")...),
		envEditRows("ACC-158", envPipelineRoutes("wf-prod")...),
		envEditRows("ACC-158",
			envCanaryCreate("wf-moved", 1, 2),
			envPipelineCreate("runs a production job", envProdStep),
			envPipelineCreate("runs no job", envApprovalStep),
			envPipelineCreate("runs a production sub-pipeline", envProdSubStep),
			envPipelineSteps("wf-staging", "runs a production job", envProdStep),
			envPipelineSteps("wf-staging", "runs no job", envApprovalStep),
			envPipelineSteps("wf-prod", "runs a staging job", envStagingStep),
		),
		envEditRows("ACC-159",
			envJobCreate("chains to a production job", `"on_complete_trigger_job":"job-prod"`),
			envJobCreate("chains to a production pipeline", `"on_complete_trigger_pipeline":"wf-prod"`),
			envJobCreate("chains on failure to a production job", `"on_failure_trigger_job":"job-prod"`),
			envJobCreate("chains on failure to a production pipeline", `"on_failure_trigger_pipeline":"wf-prod"`),
			envJobCreate("chains to a job that does not exist yet", `"on_complete_trigger_job":"later"`),
			envJobUpdate("job-staging", "chain a job to production", `{"on_complete_trigger_job":"job-prod"}`),
			envJobUpdate("job-staging", "chain a job to a production pipeline", `{"on_failure_trigger_pipeline":"wf-prod"}`),
			envJobUpdate("job-chained", "edit a job that chains to production", `{"description":"edited"}`),
			envEditRoute{name: "clone a job that chains to production", method: http.MethodPost, path: "/v1/jobs/job-chained/clone", body: `{"name":"copy","slug":"copy"}`},
		),
	)

	for _, route := range refused {
		t.Run(route.row+" an environment key may not "+route.name, func(t *testing.T) {
			t.Parallel()
			f := newEnvEditFixture(t, "env-staging", route.status)

			w := f.send(route)

			assert.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
			assert.Empty(t, f.started)
		})
	}

	allowed := slices.Concat(
		envEditRows("ACC-157", envProgressRoutes("run-staging")...),
		envEditRows("ACC-158", envPipelineRoutes("wf-staging")...),
		envEditRows("ACC-158",
			envPipelineCreate("runs a staging job", envStagingStep),
			envPipelineSteps("wf-staging", "keeps running a staging job", `{"step_ref":"run","job_id":"job-staging","timeout_secs_override":30}`),
		),
		envEditRows("ACC-159",
			envJobCreate("chains to a staging job", `"on_complete_trigger_job":"job-staging"`),
			envJobCreate("chains to itself", `"on_failure_trigger_job":"new"`),
			envJobCreate("chains to a staging pipeline", `"on_complete_trigger_pipeline":"wf-staging"`),
			envJobUpdate("job-staging", "chain a job inside staging", `{"on_complete_trigger_job":"job-staging"}`),
			envJobUpdate("job-chained", "remove a chain to production", `{"on_complete_trigger_job":""}`),
		),
	)

	for _, route := range allowed {
		t.Run(route.row+" an environment key may "+route.name, func(t *testing.T) {
			t.Parallel()
			f := newEnvEditFixture(t, "env-staging", route.status)

			w := f.send(route)

			assert.Less(t, w.Code, http.StatusMultipleChoices, w.Body.String())
			assert.NotEmpty(t, f.started)
		})
	}

	t.Run("a project key keeps every one of these routes", func(t *testing.T) {
		t.Parallel()
		for _, route := range refused {
			f := newEnvEditFixture(t, "", route.status)

			w := f.send(route)

			assert.Less(t, w.Code, http.StatusMultipleChoices, "%s: %s", route.name, w.Body.String())
		}
	})

	t.Run("ACC-157 a bulk cancel cancels only the runs of the key's environment", func(t *testing.T) {
		t.Parallel()
		f := newEnvEditFixture(t, "env-staging", domain.WfStatusRunning)

		w := f.send(envEditRoute{
			method: http.MethodPost, path: "/v1/pipeline-runs/bulk-cancel",
			body: `{"pipeline_run_ids":["run-staging","run-prod","run-old","run-missing"]}`,
		})

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, []string{"cancel run-staging"}, f.started)
	})

	t.Run("ACC-157 an environment key may not compensate a production run", func(t *testing.T) {
		t.Parallel()
		f := newEnvEditFixture(t, "env-staging", domain.WfStatusFailed)

		w := f.send(envEditRoute{method: http.MethodPost, path: "/v1/pipeline-runs/run-prod/compensate"})

		assert.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
		assert.Empty(t, f.started)
	})

	t.Run("a check that cannot be made changes nothing", func(t *testing.T) {
		t.Parallel()
		routes := slices.Concat(envProgressRoutes("run-staging"), envPipelineRoutes("wf-staging"), []envEditRoute{
			envPipelineCreate("runs a staging job", envStagingStep),
			envJobUpdate("job-staging", "chain a job to a pipeline", `{"on_complete_trigger_pipeline":"wf-staging"}`),
		})
		for _, route := range routes {
			f := newEnvEditFixture(t, "env-staging", route.status)
			f.store.ListStepsByPipelineVersionFunc = func(context.Context, string, int) ([]domain.PipelineStep, error) {
				return nil, errors.New("database unavailable")
			}
			if route.name == "create a pipeline that runs a staging job" {
				calls := 0
				getJob := f.store.GetJobFunc
				f.store.GetJobFunc = func(ctx context.Context, id string) (*domain.Job, error) {
					calls++
					if calls > 1 {
						return nil, errors.New("database unavailable")
					}
					return getJob(ctx, id)
				}
			}

			w := f.send(route)

			assert.Equal(t, http.StatusInternalServerError, w.Code, "%s: %s", route.name, w.Body.String())
			assert.Empty(t, f.started, route.name)
		}
	})
}

// envEditRows records the coverage row each route proves.
func envEditRows(row string, routes ...envEditRoute) []envEditRoute {
	for i := range routes {
		routes[i].row = row
	}
	return routes
}
