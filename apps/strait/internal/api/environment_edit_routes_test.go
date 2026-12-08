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
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// envEditRoute is one route that changes a job, a workflow, or a run. status is the run state it can act in.
type envEditRoute struct {
	name, method, path, body string
	status                   domain.WorkflowRunStatus
	row                      string
}

// newEnvEditFixture extends the start fixture with what the editing routes read
// and write. Job and workflow slugs equal their ids. job-chained is a staging
// job that already chains to job-prod.
func newEnvEditFixture(t *testing.T, environmentID string, status domain.WorkflowRunStatus) *envStartFixture {
	t.Helper()
	f := newEnvStartFixture(t, environmentID)
	ms := f.store
	ms.GetAPIKeyByHashFunc = func(context.Context, string) (*domain.APIKey, error) {
		key := eventEnvKey(f.rawKey, environmentID)
		key.Scopes = []string{domain.ScopeJobsWrite, domain.ScopeWorkflowsWrite}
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
	getWorkflow := ms.GetWorkflowFunc
	ms.GetWorkflowBySlugFunc = func(ctx context.Context, _, slug string) (*domain.Workflow, error) { return getWorkflow(ctx, slug) }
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
		return &domain.CanaryDeployment{WorkflowID: id, SourceVersion: 1, TargetVersion: 2, Status: "active"}, nil
	}
	ms.ListStepsByWorkflowFunc = func(context.Context, string) ([]domain.WorkflowStep, error) {
		return []domain.WorkflowStep{{StepRef: "run", JobID: "job-staging"}}, nil
	}
	ms.CreateWorkflowFunc = func(_ context.Context, wf *domain.Workflow) error {
		wf.ID = "new-workflow"
		f.record("create workflow " + wf.Slug)
		return nil
	}
	ms.UpdateWorkflowFunc = func(_ context.Context, wf *domain.Workflow) error {
		f.record("update workflow " + wf.ID)
		return nil
	}
	ms.DeleteWorkflowFunc = func(_ context.Context, id string) error {
		f.record("delete workflow " + id)
		return nil
	}
	ms.CreateCanaryDeploymentFunc = func(_ context.Context, canary *domain.CanaryDeployment) error {
		f.record("canary " + canary.WorkflowID)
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

	getRun := ms.GetWorkflowRunFunc
	ms.GetWorkflowRunFunc = func(ctx context.Context, id string) (*domain.WorkflowRun, error) {
		run, err := getRun(ctx, id)
		if err != nil {
			return nil, err
		}
		run.Status = status
		return run, nil
	}
	ms.GetStepRunByWorkflowRunAndRefFunc = func(_ context.Context, runID, ref string) (*domain.WorkflowStepRun, error) {
		return &domain.WorkflowStepRun{ID: "sr-" + runID, WorkflowRunID: runID, StepRef: ref, Status: domain.StepCompleted}, nil
	}
	ms.CancelNonTerminalStepRunsScopedFunc = func(_ context.Context, _ store.ProjectScope, id string, _ time.Time, _ string) (int64, error) {
		f.record("cancel steps " + id)
		return 1, nil
	}
	ms.BulkCancelWorkflowRunsScopedFunc = func(_ context.Context, _ store.ProjectScope, ids []string, _ time.Time) ([]string, error) {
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
	req := httptest.NewRequest(route.method, route.path, strings.NewReader(route.body))
	req.Header.Set("Authorization", "Bearer "+f.rawKey)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	f.srv.ServeHTTP(w, req)
	return w
}

func envProgressRoutes(runID string) []envEditRoute {
	base := "/v1/workflow-runs/" + runID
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

func envWorkflowRoutes(workflowID string) []envEditRoute {
	base := "/v1/workflows/" + workflowID
	return []envEditRoute{
		{name: "edit " + workflowID, method: http.MethodPatch, path: base, body: `{"description":"edited"}`},
		{name: "delete " + workflowID, method: http.MethodDelete, path: base},
		{name: "clone " + workflowID, method: http.MethodPost, path: base + "/clone", body: `{}`},
		{name: "move canary traffic of " + workflowID, method: http.MethodPatch, path: base + "/canary", body: `{"traffic_pct":50}`},
		{name: "roll back the canary of " + workflowID, method: http.MethodPost, path: base + "/canary/rollback"},
		envCanaryCreate(workflowID, 1, 2),
	}
}

func envCanaryCreate(workflowID string, source, target int) envEditRoute {
	body, err := json.Marshal(map[string]any{
		"workflow_id": workflowID, "source_version": source, "target_version": target, "traffic_pct": 10,
	})
	if err != nil {
		panic(err)
	}
	return envEditRoute{
		name: "create a canary on " + workflowID, method: http.MethodPost, path: "/v1/canary-deployments", body: string(body),
	}
}

func envWorkflowCreate(name, steps string) envEditRoute {
	return envEditRoute{
		name: "create a workflow that " + name, method: http.MethodPost, path: "/v1/workflows",
		body: `{"project_id":"proj-1","name":"new","slug":"new","steps":[` + steps + `]}`,
	}
}

func envWorkflowSteps(workflowID, name, steps string) envEditRoute {
	return envEditRoute{
		name: "edit " + workflowID + " so that it " + name, method: http.MethodPatch,
		path: "/v1/workflows/" + workflowID, body: `{"steps":[` + steps + `]}`,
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
	envProdSubStep  = `{"step_ref":"run","step_type":"sub_workflow","sub_workflow_id":"wf-prod"}`
)

func TestEnvironmentKeyEditRoutes(t *testing.T) {
	t.Parallel()

	refused := slices.Concat(
		envEditRows("ACC-157", envProgressRoutes("run-prod")...),
		envEditRows("ACC-157", envProgressRoutes("run-old")...),
		envEditRows("ACC-158", envWorkflowRoutes("wf-prod")...),
		envEditRows("ACC-158",
			envCanaryCreate("wf-moved", 1, 2),
			envWorkflowCreate("runs a production job", envProdStep),
			envWorkflowCreate("runs no job", envApprovalStep),
			envWorkflowCreate("runs a production sub-workflow", envProdSubStep),
			envWorkflowSteps("wf-staging", "runs a production job", envProdStep),
			envWorkflowSteps("wf-staging", "runs no job", envApprovalStep),
			envWorkflowSteps("wf-prod", "runs a staging job", envStagingStep),
		),
		envEditRows("ACC-159",
			envJobCreate("chains to a production job", `"on_complete_trigger_job":"job-prod"`),
			envJobCreate("chains to a production workflow", `"on_complete_trigger_workflow":"wf-prod"`),
			envJobCreate("chains on failure to a production job", `"on_failure_trigger_job":"job-prod"`),
			envJobCreate("chains on failure to a production workflow", `"on_failure_trigger_workflow":"wf-prod"`),
			envJobCreate("chains to a job that does not exist yet", `"on_complete_trigger_job":"later"`),
			envJobUpdate("job-staging", "chain a job to production", `{"on_complete_trigger_job":"job-prod"}`),
			envJobUpdate("job-staging", "chain a job to a production workflow", `{"on_failure_trigger_workflow":"wf-prod"}`),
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
		envEditRows("ACC-158", envWorkflowRoutes("wf-staging")...),
		envEditRows("ACC-158",
			envWorkflowCreate("runs a staging job", envStagingStep),
			envWorkflowSteps("wf-staging", "keeps running a staging job", `{"step_ref":"run","job_id":"job-staging","timeout_secs_override":30}`),
		),
		envEditRows("ACC-159",
			envJobCreate("chains to a staging job", `"on_complete_trigger_job":"job-staging"`),
			envJobCreate("chains to itself", `"on_failure_trigger_job":"new"`),
			envJobCreate("chains to a staging workflow", `"on_complete_trigger_workflow":"wf-staging"`),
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
			method: http.MethodPost, path: "/v1/workflow-runs/bulk-cancel",
			body: `{"workflow_run_ids":["run-staging","run-prod","run-old","run-missing"]}`,
		})

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, []string{"cancel run-staging", "cancel steps run-staging"}, f.started)
	})

	t.Run("ACC-157 an environment key may not compensate a production run", func(t *testing.T) {
		t.Parallel()
		f := newEnvEditFixture(t, "env-staging", domain.WfStatusFailed)

		w := f.send(envEditRoute{method: http.MethodPost, path: "/v1/workflow-runs/run-prod/compensate"})

		assert.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
		assert.Empty(t, f.started)
	})

	t.Run("a check that cannot be made changes nothing", func(t *testing.T) {
		t.Parallel()
		routes := slices.Concat(envProgressRoutes("run-staging"), envWorkflowRoutes("wf-staging"), []envEditRoute{
			envWorkflowCreate("runs a staging job", envStagingStep),
			envJobUpdate("job-staging", "chain a job to a workflow", `{"on_complete_trigger_workflow":"wf-staging"}`),
		})
		for _, route := range routes {
			f := newEnvEditFixture(t, "env-staging", route.status)
			f.store.ListStepsByWorkflowVersionFunc = func(context.Context, string, int) ([]domain.WorkflowStep, error) {
				return nil, errors.New("database unavailable")
			}
			if route.name == "create a workflow that runs a staging job" {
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
