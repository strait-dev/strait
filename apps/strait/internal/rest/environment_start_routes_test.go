package rest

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

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

// envStartFixture is one project with a job and a pipeline in each of two
// environments, and a pipeline that has since moved from production to staging.
// started records everything a request caused to run or to be wired to run.
type envStartFixture struct {
	srv    *Server
	store  *APIStoreMock
	rawKey string
	engine *mockPipelineTrigger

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
	// pipeline id, then version, to the job its one step runs.
	versions := map[string]map[int]string{
		"wf-staging": {1: "job-staging", 2: "job-staging"},
		"wf-prod":    {1: "job-prod", 2: "job-prod"},
		"wf-moved":   {1: "job-prod", 2: "job-staging"},
	}
	pipelineRuns := map[string]domain.PipelineRun{
		"run-staging": {PipelineID: "wf-staging", PipelineVersion: 2},
		"run-prod":    {PipelineID: "wf-prod", PipelineVersion: 2},
		// Started before wf-moved left production, so a retry runs job-prod.
		"run-old": {PipelineID: "wf-moved", PipelineVersion: 1},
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
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			if _, ok := versions[id]; !ok {
				return nil, store.ErrPipelineNotFound
			}
			return &domain.Pipeline{ID: id, ProjectID: "proj-1", Slug: id, Enabled: true, Version: 2}, nil
		},
		ListStepsByPipelineVersionFunc: func(_ context.Context, id string, version int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{StepRef: "run", JobID: versions[id][version]}}, nil
		},
		GetActiveCanaryDeploymentFunc: func(context.Context, store.ProjectScope, string) (*domain.CanaryDeployment, error) {
			return nil, domain.ErrCanaryNotFound
		},
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			run, ok := pipelineRuns[id]
			if !ok {
				return nil, store.ErrPipelineRunNotFound
			}
			run.ID, run.ProjectID, run.Status = id, "proj-1", domain.WfStatusFailed
			return &run, nil
		},
		GetStepRunByPipelineRunAndRefFunc: func(_ context.Context, runID, ref string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "sr-" + runID, PipelineRunID: runID, StepRef: ref, Status: domain.StepFailed}, nil
		},
		ListStepRunsByPipelineRunFunc: func(_ context.Context, runID string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{{ID: "sr-" + runID, PipelineRunID: runID, StepRef: "run", Status: domain.StepFailed}}, nil
		},
		UpdatePipelineRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, id string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
			f.record("move " + id)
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
	engine := &mockPipelineTrigger{
		triggerPipelineFn: func(_ context.Context, pipelineID, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride) (*domain.PipelineRun, error) {
			f.record("trigger " + pipelineID)
			return &domain.PipelineRun{ID: "new", PipelineID: pipelineID, ProjectID: "proj-1"}, nil
		},
	}
	f.store, f.engine = ms, engine
	f.srv = newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, engine, engine)
	f.srv.runControls = reachingControls{f}
	return f
}

// reachingControls does what it is asked to every pipeline run that the caller reaches, by the check of the server.
type reachingControls struct{ f *envStartFixture }

func (c reachingControls) Cancel(ctx context.Context, scope store.TenantScope, id string, _ runs.Request) (runs.Outcome, error) {
	return c.control(ctx, scope, runs.OperationCancel, id)
}

func (c reachingControls) Pause(ctx context.Context, scope store.TenantScope, id string, _ runs.Request) (runs.Outcome, error) {
	return c.control(ctx, scope, runs.OperationPause, id)
}

func (c reachingControls) Resume(ctx context.Context, scope store.TenantScope, id string, _ runs.Request) (runs.Outcome, error) {
	return c.control(ctx, scope, runs.OperationResume, id)
}

func (c reachingControls) Replay(ctx context.Context, scope store.TenantScope, id string, _ runs.ReplayRequest) (runs.Replay, error) {
	return runs.Replay{RunID: id, OriginalID: id, Kind: domain.RunKindPipeline}, c.act(ctx, scope, runs.OperationReplay, id)
}

func (c reachingControls) CancelAll(ctx context.Context, scope store.TenantScope, ids []string, by runs.Request) ([]runs.BulkCancel, error) {
	return lo.Map(ids, func(id string, _ int) runs.BulkCancel {
		out, err := c.Cancel(ctx, scope, id, by)
		return runs.BulkCancel{Outcome: out, Err: err}
	}), nil
}

func (c reachingControls) ReplayAll(ctx context.Context, scope store.TenantScope, ids []string, req runs.ReplayRequest) ([]runs.BulkReplay, error) {
	return lo.Map(ids, func(id string, _ int) runs.BulkReplay {
		made, err := c.Replay(ctx, scope, id, req)
		return runs.BulkReplay{Replay: made, Err: err}
	}), nil
}

func (c reachingControls) act(ctx context.Context, scope store.TenantScope, operation runs.Operation, id string) error {
	run, err := c.f.store.GetPipelineRun(ctx, id)
	if errors.Is(err, store.ErrPipelineRunNotFound) || (err == nil && run.ProjectID != scope.ProjectID()) {
		return store.ErrRunNotFound
	}
	if err != nil {
		return err
	}
	if reached, err := c.f.srv.reachesPipelineRun(ctx, scope, run); err != nil || !reached {
		return lo.CoalesceOrEmpty(err, store.ErrRunNotFound)
	}
	c.f.record(string(operation) + " " + id)
	return nil
}

func (c reachingControls) control(ctx context.Context, scope store.TenantScope, operation runs.Operation, id string) (runs.Outcome, error) {
	return runs.Outcome{RunID: id, Kind: domain.RunKindPipeline, Changed: true}, c.act(ctx, scope, operation, id)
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

func envStartTrigger(pipelineID string) envStartRoute {
	return envStartRoute{"trigger " + pipelineID, "/v2/pipelines/" + pipelineID + "/trigger", `{"project_id":"proj-1"}`, ""}
}

func envStartRetries(runID string) []envStartRoute {
	path := "/v2/runs/" + runID + "/replay"
	return []envStartRoute{
		{"replay " + runID, path, `{"from":"start"}`, ""},
		{"replay what is unfinished of " + runID, path, `{"from":"unfinished"}`, ""},
		{"replay a step of " + runID, path, `{"from":"step","step":"run"}`, ""},
	}
}

func envStartSubscribe(targetType, targetID string) envStartRoute {
	return envStartRoute{
		"subscribe " + targetID, "/v2/event-triggers",
		`{"event_source_id":"src-1","target":{"kind":"` + targetType + `","id":"` + targetID + `"}}`, "",
	}
}

func TestEnvironmentKeyStartRoutes(t *testing.T) {
	t.Parallel()

	refused := slices.Concat(
		envStartRows("ACC-154", envStartTrigger("wf-prod")),
		envStartRows("ACC-155", envStartRetries("run-prod")...),
		envStartRows("ACC-155", envStartRetries("run-old")...),
		envStartRows("ACC-156", envStartSubscribe("job", "job-prod"), envStartSubscribe("pipeline", "wf-prod")),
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
		envStartRows("ACC-156", envStartSubscribe("job", "job-staging"), envStartSubscribe("pipeline", "wf-staging")),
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
		f.store.ListStepsByPipelineVersionFunc = func(context.Context, string, int) ([]domain.PipelineStep, error) {
			return nil, errors.New("database unavailable")
		}

		for _, route := range append(envStartRetries("run-staging"), envStartTrigger("wf-staging")) {
			assert.Equal(t, http.StatusInternalServerError, f.post(route.path, route.body).Code, route.name)
		}
		assert.Empty(t, f.started)
	})

	t.Run("ACC-155 a bulk replay replays only the runs of the key's environment", func(t *testing.T) {
		t.Parallel()
		f := newEnvStartFixture(t, "env-staging")

		w := f.post("/v2/runs/bulk-replay", `{"from":"unfinished","run_ids":["run-staging","run-prod","run-old"]}`)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"replayed":1`)
		assert.Equal(t, []string{"replay run-staging"}, f.started)
	})
}

// envStartRows records the coverage row each route proves.
func envStartRows(row string, routes ...envStartRoute) []envStartRoute {
	for i := range routes {
		routes[i].row = row
	}
	return routes
}
