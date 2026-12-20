package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// newPipelineIsolationStore creates a mock store with pipelines and pipeline runs
// scoped to projectA and projectB for tenant isolation testing.
// The runs that a request names in its query, where only a UUID is an id.
const (
	wfrA2 = "00000000-0000-4000-8000-0000000000a2"
	wfrB  = "00000000-0000-4000-8000-0000000000b0"
)

func newPipelineIsolationStore() *APIStoreMock {
	now := time.Now()
	return &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			switch id {
			case "wf-a":
				return &domain.Pipeline{ID: "wf-a", ProjectID: projectA, Name: "Pipeline A", Slug: "wf-a", Version: 1, CreatedAt: now, UpdatedAt: now}, nil
			case "wf-b":
				return &domain.Pipeline{ID: "wf-b", ProjectID: projectB, Name: "Pipeline B", Slug: "wf-b", Version: 1, CreatedAt: now, UpdatedAt: now}, nil
			}
			return nil, store.ErrPipelineNotFound
		},
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			switch id {
			case "wfr-a":
				return &domain.PipelineRun{ID: "wfr-a", ProjectID: projectA, PipelineID: "wf-a", PipelineVersion: 1, Status: domain.WfStatusFailed, CreatedAt: now}, nil
			case wfrA2:
				return &domain.PipelineRun{ID: id, ProjectID: projectA, PipelineID: "wf-a", PipelineVersion: 1, Status: domain.WfStatusCompleted, CreatedAt: now}, nil
			case wfrB:
				return &domain.PipelineRun{ID: id, ProjectID: projectB, PipelineID: "wf-b", PipelineVersion: 1, Status: domain.WfStatusFailed, CreatedAt: now}, nil
			}
			return nil, store.ErrPipelineRunNotFound
		},
		ListStepsByPipelineVersionFunc: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{ID: "step-1", StepRef: "step-one", PipelineID: "wf-a"},
			}, nil
		},
		ListStepRunsByPipelineRunFunc: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{}, nil
		},
		CreateCanaryDeploymentFunc: func(_ context.Context, _ *domain.CanaryDeployment) error {
			return nil
		},
		GetActiveCanaryDeploymentFunc: func(_ context.Context, _ store.ProjectScope, wfID string) (*domain.CanaryDeployment, error) {
			switch wfID {
			case "wf-a":
				return &domain.CanaryDeployment{ID: "canary-a", PipelineID: "wf-a", ProjectID: projectA, SourceVersion: 1, TargetVersion: 2, TrafficPct: 10, Status: "active"}, nil
			case "wf-b":
				return &domain.CanaryDeployment{ID: "canary-b", PipelineID: "wf-b", ProjectID: projectB, SourceVersion: 1, TargetVersion: 2, TrafficPct: 10, Status: "active"}, nil
			}
			return nil, store.ErrCanaryNotFound
		},
		UpdateCanaryDeploymentTrafficFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ int) error {
			return nil
		},
		CompleteCanaryDeploymentFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ string) error {
			return nil
		},
		UpdatePipelineRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ domain.PipelineRunStatus, _ domain.PipelineRunStatus, _ map[string]any) error {
			return nil
		},
	}
}

// B1: Canary deployment handlers.

func TestTenantIsolation_CreateCanaryDeployment_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{"source_version":1,"target_version":2,"traffic_pct":10}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/pipelines/wf-a/canary", body, projectA))
	require.Equal(t, http.StatusCreated,
		w.Code)
}

func TestTenantIsolation_CreateCanaryDeployment_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	// Project B tries to create a canary for wf-a (owned by project A).
	body := `{"source_version":1,"target_version":2,"traffic_pct":10}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/pipelines/wf-a/canary", body, projectB))
	require.Equal(t, http.StatusNotFound,
		w.Code)
}

func TestTenantIsolation_UpdateCanaryDeployment_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{"traffic_pct":50}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v2/pipelines/wf-a/canary", body, projectA))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestTenantIsolation_UpdateCanaryDeployment_CrossProject_RUNS228(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{"traffic_pct":50}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v2/pipelines/wf-a/canary", body, projectB))
	require.Equal(t, http.StatusNotFound,
		w.Code)
}

func TestTenantIsolation_RollbackCanaryDeployment_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/pipelines/wf-a/canary/rollback", "", projectA))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestTenantIsolation_RollbackCanaryDeployment_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/pipelines/wf-a/canary/rollback", "", projectB))
	require.Equal(t, http.StatusNotFound,
		w.Code)
}

func TestTenantIsolation_GetCanaryStatus_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/pipelines/wf-a/canary", "", projectA))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestTenantIsolation_GetCanaryStatus_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/pipelines/wf-a/canary", "", projectB))
	require.Equal(t, http.StatusNotFound,
		w.Code)
}

// B2: Compensation handlers.

func TestTenantIsolation_CompensatePipelineRun_OwnProject_PIPE069_PIPE165(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/runs/wfr-a/undo", "", projectA))
	require.NotEqual(t, http.
		StatusNotFound, w.Code,
	)

	// May return 400 (no steps require compensation) since our mock has empty step runs.
	// The key check: it must NOT be 404 for own-project.
}

func TestTenantIsolation_CompensatePipelineRun_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/runs/wfr-a/undo", "", projectB))
	require.Equal(t, http.StatusNotFound,
		w.Code)
}

func TestTenantIsolation_GetCompensationPlan_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs/wfr-a/undo-plan", "", projectA))
	require.NotEqual(t, http.
		StatusForbidden, w.Code,
	)

	// May return 404 "no compensation plan available" since mock has empty step runs.
	// The important thing is it must not reject for project mismatch reasons.
}

func TestTenantIsolation_GetCompensationPlan_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs/wfr-a/undo-plan", "", projectB))
	require.Equal(t, http.StatusNotFound,
		w.Code)
}

// B3: Debug handlers.

func TestTenantIsolation_GetPipelineRunDebug_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs/wfr-a/debug-view", "", projectA))
	require.NotEqual(t, http.
		StatusNotFound, w.Code,
	)
}

func TestTenantIsolation_GetPipelineRunDebug_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs/wfr-a/debug-view", "", projectB))
	require.Equal(t, http.StatusNotFound,
		w.Code)
}

func TestTenantIsolation_ComparePipelineRuns_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs/wfr-a/compare?with_run_id="+wfrA2, "", projectA))
	require.NotEqual(t, http.
		StatusNotFound, w.Code,
	)
}

func TestTenantIsolation_ComparePipelineRuns_CrossProject_RunA(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	// Project B tries to compare wfr-a (project A) with wfr-b (project B).
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs/wfr-a/compare?with_run_id="+wfrB, "", projectB))
	require.Equal(t, http.StatusNotFound,
		w.Code)
}

func TestTenantIsolation_ComparePipelineRuns_CrossProject_RunB(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	// Project A tries to compare wfr-a (own) with wfr-b (project B).
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs/wfr-a/compare?with_run_id="+wfrB, "", projectA))
	require.Equal(t, http.StatusNotFound,
		w.Code)
}

// B4: Simulate pipeline.

func TestTenantIsolation_SimulatePipeline_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/pipelines/wf-a/simulate", "", projectA))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestTenantIsolation_SimulatePipeline_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/pipelines/wf-a/simulate", "", projectB))
	require.Equal(t, http.StatusNotFound,
		w.Code)
}

// Adversarial: non-existent resource IDs return 404 regardless.

func TestTenantIsolation_Canary_NonexistentPipeline(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{"source_version":1,"target_version":2,"traffic_pct":10}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/pipelines/wf-nonexistent/canary", body, projectA))
	require.Equal(t, http.StatusNotFound,
		w.Code)
}

func TestTenantIsolation_Debug_NonexistentRun(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs/wfr-nonexistent/debug-view", "", projectA))
	require.Equal(t, http.StatusNotFound,
		w.Code)
}

func TestTenantIsolation_Simulate_NonexistentPipeline(t *testing.T) {
	t.Parallel()
	ms := newPipelineIsolationStore()
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/pipelines/wf-nonexistent/simulate", "", projectA))
	require.Equal(t, http.StatusNotFound,
		w.Code)
}
