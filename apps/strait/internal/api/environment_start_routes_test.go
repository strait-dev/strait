package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// envStartFixture is one project with a job and a workflow in each of two
// environments, and a workflow that has since moved from production to staging.
// started records everything a request caused to run or to be wired to run.
type envStartFixture struct {
	srv    *Server
	store  *APIStoreMock
	rawKey string
	engine *mockWorkflowTrigger

	mu      sync.Mutex
	started []string
}

func (f *envStartFixture) record(what string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.started = append(f.started, what)
}

func newEnvStartFixture(t *testing.T, environmentID string) *envStartFixture {
	t.Helper()
	f := &envStartFixture{rawKey: "strait_environment_start_key_for_tests_1"}
	jobs := map[string]string{"job-staging": "env-staging", "job-prod": "env-prod"}
	// workflow id, then version, to the job its one step runs.
	versions := map[string]map[int]string{
		"wf-staging": {1: "job-staging", 2: "job-staging"},
		"wf-prod":    {1: "job-prod", 2: "job-prod"},
		"wf-moved":   {1: "job-prod", 2: "job-staging"},
	}
	runs := map[string]domain.WorkflowRun{
		"run-staging": {WorkflowID: "wf-staging", WorkflowVersion: 2},
		"run-prod":    {WorkflowID: "wf-prod", WorkflowVersion: 2},
		// Started before wf-moved left production, so a retry runs job-prod.
		"run-old": {WorkflowID: "wf-moved", WorkflowVersion: 1},
	}

	key := eventEnvKey(f.rawKey, environmentID)
	ms := &APIStoreMock{
		GetAPIKeyByHashFunc: func(context.Context, string) (*domain.APIKey, error) { return key, nil },
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			env, ok := jobs[id]
			if !ok {
				return nil, store.ErrJobNotFound
			}
			return &domain.Job{ID: id, ProjectID: "proj-1", EnvironmentID: env, Enabled: true}, nil
		},
		GetWorkflowFunc: func(_ context.Context, id string) (*domain.Workflow, error) {
			if _, ok := versions[id]; !ok {
				return nil, store.ErrWorkflowNotFound
			}
			return &domain.Workflow{ID: id, ProjectID: "proj-1", Enabled: true, Version: 2}, nil
		},
		ListStepsByWorkflowVersionFunc: func(_ context.Context, id string, version int) ([]domain.WorkflowStep, error) {
			return []domain.WorkflowStep{{StepRef: "run", JobID: versions[id][version]}}, nil
		},
		GetActiveCanaryDeploymentFunc: func(context.Context, store.ProjectScope, string) (*domain.CanaryDeployment, error) {
			return nil, domain.ErrCanaryNotFound
		},
		GetWorkflowRunFunc: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
			run, ok := runs[id]
			if !ok {
				return nil, store.ErrWorkflowRunNotFound
			}
			run.ID, run.ProjectID, run.Status = id, "proj-1", domain.WfStatusFailed
			return &run, nil
		},
		GetStepRunByWorkflowRunAndRefFunc: func(_ context.Context, runID, ref string) (*domain.WorkflowStepRun, error) {
			return &domain.WorkflowStepRun{ID: "sr-" + runID, WorkflowRunID: runID, StepRef: ref, Status: domain.StepFailed}, nil
		},
		ListStepRunsByWorkflowRunFunc: func(_ context.Context, runID string, _ int, _ *domain.PageCursor) ([]domain.WorkflowStepRun, error) {
			return []domain.WorkflowStepRun{{ID: "sr-" + runID, WorkflowRunID: runID, StepRef: "run", Status: domain.StepFailed}}, nil
		},
		UpdateWorkflowRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, id string, _, _ domain.WorkflowRunStatus, _ map[string]any) error {
			f.record("reopen " + id)
			return nil
		},
		UpdateStepRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, id string, _ domain.StepRunStatus, _ map[string]any) error {
			f.record("reset " + id)
			return nil
		},
		GetEventSourceFunc: func(_ context.Context, id, projectID string) (*domain.EventSource, error) {
			return &domain.EventSource{ID: id, ProjectID: projectID, Enabled: true}, nil
		},
		CreateEventSubscriptionFunc: func(_ context.Context, sub *domain.EventSubscription) error {
			f.record("subscribe " + sub.TargetID)
			return nil
		},
		AppendAuditEventsFunc: func(context.Context, ...*domain.AuditEvent) error { return nil },
	}
	engine := &mockWorkflowTrigger{
		triggerWorkflowFn: func(_ context.Context, workflowID, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride) (*domain.WorkflowRun, error) {
			f.record("trigger " + workflowID)
			return &domain.WorkflowRun{ID: "new", WorkflowID: workflowID, ProjectID: "proj-1"}, nil
		},
		retryWorkflowRunFn: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
			f.record("retry " + id)
			return &domain.WorkflowRun{ID: "new", ProjectID: "proj-1"}, nil
		},
		resumeWorkflowFn: func(_ context.Context, id string) error {
			f.record("resume " + id)
			return nil
		},
		reopenStepsFn: func(_ context.Context, id string, _ []string) (int, error) {
			f.record("reopen " + id)
			return 1, nil
		},
	}
	f.store, f.engine = ms, engine
	f.srv = newWorkflowTestServerWithCallback(t, ms, &mockQueue{}, nil, engine, engine)
	return f
}

func (f *envStartFixture) post(path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+f.rawKey)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	f.srv.ServeHTTP(w, req)
	return w
}

// envStartRoute is one route that starts work, aimed at a target by id.
type envStartRoute struct {
	name, path, body, row string
}

func envStartTrigger(workflowID string) envStartRoute {
	return envStartRoute{"trigger " + workflowID, "/v1/workflows/" + workflowID + "/trigger", `{"project_id":"proj-1"}`, ""}
}

func envStartRetries(runID string) []envStartRoute {
	base := "/v1/workflow-runs/" + runID
	return []envStartRoute{
		{"retry " + runID, base + "/retry", "", ""},
		{"retry a step of " + runID, base + "/steps/run/retry", "", ""},
		{"replay a subtree of " + runID, base + "/steps/run/replay-subtree", "", ""},
	}
}

func envStartSubscribe(targetType, targetID string) envStartRoute {
	return envStartRoute{
		"subscribe " + targetID, "/v1/event-sources/src-1/subscribe",
		`{"target_type":"` + targetType + `","target_id":"` + targetID + `"}`, "",
	}
}

func TestEnvironmentKeyStartRoutes(t *testing.T) {
	t.Parallel()

	refused := slices.Concat(
		envStartRows("ACC-154", envStartTrigger("wf-prod")),
		envStartRows("ACC-155", envStartRetries("run-prod")...),
		envStartRows("ACC-155", envStartRetries("run-old")...),
		envStartRows("ACC-156", envStartSubscribe("job", "job-prod"), envStartSubscribe("workflow", "wf-prod")),
	)

	for _, route := range refused {
		t.Run(route.row+" an environment key may not "+route.name, func(t *testing.T) {
			t.Parallel()
			f := newEnvStartFixture(t, "env-staging")

			w := f.post(route.path, route.body)

			assert.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
			assert.Empty(t, f.started)
		})
	}

	allowed := slices.Concat(
		envStartRows("ACC-154", envStartTrigger("wf-staging"), envStartTrigger("wf-moved")),
		envStartRows("ACC-155", envStartRetries("run-staging")...),
		envStartRows("ACC-156", envStartSubscribe("job", "job-staging"), envStartSubscribe("workflow", "wf-staging")),
	)

	for _, route := range allowed {
		t.Run(route.row+" an environment key may "+route.name, func(t *testing.T) {
			t.Parallel()
			f := newEnvStartFixture(t, "env-staging")

			w := f.post(route.path, route.body)

			assert.Less(t, w.Code, http.StatusMultipleChoices, w.Body.String())
			assert.NotEmpty(t, f.started)
		})
	}

	for _, route := range refused {
		t.Run(route.row+" a project key may "+route.name, func(t *testing.T) {
			t.Parallel()
			f := newEnvStartFixture(t, "")

			w := f.post(route.path, route.body)

			assert.Less(t, w.Code, http.StatusMultipleChoices, w.Body.String())
			assert.NotEmpty(t, f.started)
		})
	}

	t.Run("a check that cannot be made starts nothing", func(t *testing.T) {
		t.Parallel()
		f := newEnvStartFixture(t, "env-staging")
		f.store.ListStepsByWorkflowVersionFunc = func(context.Context, string, int) ([]domain.WorkflowStep, error) {
			return nil, errors.New("database unavailable")
		}

		for _, route := range append(envStartRetries("run-staging"), envStartTrigger("wf-staging")) {
			assert.Equal(t, http.StatusInternalServerError, f.post(route.path, route.body).Code, route.name)
		}
		assert.Empty(t, f.started)
	})

	t.Run("ACC-155 a bulk replay retries only the runs of the key's environment", func(t *testing.T) {
		t.Parallel()
		f := newEnvStartFixture(t, "env-staging")

		w := f.post("/v1/workflow-runs/bulk-replay", `{"workflow_run_ids":["run-staging","run-prod","run-old"]}`)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"replayed":1`)
		assert.Equal(t, []string{"retry run-staging"}, f.started)
	})
}

// envStartRows records the coverage row each route proves.
func envStartRows(row string, routes ...envStartRoute) []envStartRoute {
	for i := range routes {
		routes[i].row = row
	}
	return routes
}
