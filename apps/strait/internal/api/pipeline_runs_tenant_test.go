package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

// newPipelineRunIsolationStore creates a mock store with pipeline runs scoped
// to projectA and projectB for tenant isolation testing of pipeline run handlers.
func newPipelineRunIsolationStore() *APIStoreMock {
	now := time.Now()
	startedAt := now.Add(-5 * time.Minute)
	return &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			switch id {
			case "wf-a":
				return &domain.Pipeline{ID: "wf-a", ProjectID: projectA, Name: "Pipeline A", Slug: "wf-a", Version: 1, CreatedAt: now, UpdatedAt: now}, nil
			case "wf-b":
				return &domain.Pipeline{ID: "wf-b", ProjectID: projectB, Name: "Pipeline B", Slug: "wf-b", Version: 1, CreatedAt: now, UpdatedAt: now}, nil
			}
			return nil, errors.New("pipeline not found")
		},
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			switch id {
			case "wfr-a":
				return &domain.PipelineRun{ID: "wfr-a", ProjectID: projectA, PipelineID: "wf-a", PipelineVersion: 1, Status: domain.WfStatusRunning, StartedAt: &startedAt, CreatedAt: now}, nil
			case "wfr-a-paused":
				return &domain.PipelineRun{ID: "wfr-a-paused", ProjectID: projectA, PipelineID: "wf-a", PipelineVersion: 1, Status: domain.WfStatusPaused, StartedAt: &startedAt, CreatedAt: now}, nil
			case "wfr-a-failed":
				return &domain.PipelineRun{ID: "wfr-a-failed", ProjectID: projectA, PipelineID: "wf-a", PipelineVersion: 1, Status: domain.WfStatusFailed, StartedAt: &startedAt, CreatedAt: now}, nil
			case "wfr-b":
				return &domain.PipelineRun{ID: "wfr-b", ProjectID: projectB, PipelineID: "wf-b", PipelineVersion: 1, Status: domain.WfStatusRunning, StartedAt: &startedAt, CreatedAt: now}, nil
			case "wfr-b-paused":
				return &domain.PipelineRun{ID: "wfr-b-paused", ProjectID: projectB, PipelineID: "wf-b", PipelineVersion: 1, Status: domain.WfStatusPaused, StartedAt: &startedAt, CreatedAt: now}, nil
			case "wfr-b-failed":
				return &domain.PipelineRun{ID: "wfr-b-failed", ProjectID: projectB, PipelineID: "wf-b", PipelineVersion: 1, Status: domain.WfStatusFailed, StartedAt: &startedAt, CreatedAt: now}, nil
			}
			return nil, errors.New("pipeline run not found")
		},
		ListPipelineRunsFunc: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineRun, error) {
			return []domain.PipelineRun{}, nil
		},
		ListPipelineRunLabelsFunc: func(_ context.Context, _ string) (map[string]string, error) {
			return map[string]string{"env": "prod"}, nil
		},
		ListStepRunsByPipelineRunFunc: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{}, nil
		},
		ListStepsByPipelineVersionFunc: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{ID: "step-1", StepRef: "step-one", PipelineID: "wf-a"},
			}, nil
		},
		ListPipelineStepDecisionsFunc: func(_ context.Context, _ string, _ string, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepDecision, error) {
			return []domain.PipelineStepDecision{}, nil
		},
		UpdatePipelineRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ domain.PipelineRunStatus, _ domain.PipelineRunStatus, _ map[string]any) error {
			return nil
		},
		CancelNonTerminalStepRunsScopedFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ time.Time, _ string) (int64, error) {
			return 0, nil
		},
		CancelJobRunsByPipelineRunScopedFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ time.Time, _ string) (int64, error) {
			return 0, nil
		},
		CancelEventTriggersByPipelineRunScopedFunc: func(_ context.Context, _ store.TenantScope, _ string) (int64, error) {
			return 0, nil
		},
		MarkJobRunsPausedByPipelineRunFunc: func(_ context.Context, _ string) (int64, error) {
			return 0, nil
		},
		GetStepRunByPipelineRunAndRefFunc: func(_ context.Context, _ string, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "sr-1", StepRef: "step-one", Status: domain.StepFailed}, nil
		},
		UpdateStepRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		GetPipelineStepApprovalByStepRunIDFunc: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
			return &domain.PipelineStepApproval{ID: "approval-1"}, nil
		},
	}
}

func newPipelineRunTestServerWithCallback(t *testing.T, s APIStore) *Server {
	t.Helper()
	trigger := &mockPipelineTrigger{
		retryPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: "wfr-new", ProjectID: projectA, PipelineID: "wf-a", Status: domain.WfStatusRunning}, nil
		},
	}
	cfg := &config.Config{
		InternalSecret:      "test-secret-value",
		MaxBulkTriggerItems: 500,
		JWTSigningKey:       testJWTSigningKey,
	}
	srv := NewServer(ServerDeps{
		Config:           cfg,
		Store:            s,
		Queue:            &mockQueue{},
		PipelineCallback: trigger,
		PipelineEngine:   trigger,
	})
	closeOnCleanup(t, srv)
	return srv
}

// handleListPipelineRuns tenant isolation.

func TestTenantIsolation_ListPipelineRuns_OwnProject_PIPE068(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipelines/wf-a/runs", "", projectA))
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestTenantIsolation_ListPipelineRuns_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipelines/wf-a/runs", "", projectB))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

// handleGetPipelineRun tenant isolation.

func TestTenantIsolation_GetPipelineRun_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs/wfr-a", "", projectA))
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestTenantIsolation_GetPipelineRun_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs/wfr-a", "", projectB))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

// handleCancelPipelineRun tenant isolation.

func TestTenantIsolation_CancelPipelineRun_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodDelete, "/v1/pipeline-runs/wfr-a", "", projectA))
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestTenantIsolation_CancelPipelineRun_CrossProject_WFL105(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodDelete, "/v1/pipeline-runs/wfr-a", "", projectB))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

// handlePausePipelineRun tenant isolation.

func TestTenantIsolation_PausePipelineRun_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wfr-a/pause", "", projectA))
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestTenantIsolation_PausePipelineRun_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wfr-a/pause", "", projectB))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

// handleResumePipelineRun tenant isolation.

func TestTenantIsolation_ResumePipelineRun_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wfr-a-paused/resume", "", projectA))
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestTenantIsolation_ResumePipelineRun_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wfr-a-paused/resume", "", projectB))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

// handleGetPipelineRunLabels tenant isolation.

func TestTenantIsolation_GetPipelineRunLabels_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs/wfr-a/labels", "", projectA))
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestTenantIsolation_GetPipelineRunLabels_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs/wfr-a/labels", "", projectB))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

// handleListPipelineStepRuns tenant isolation.

func TestTenantIsolation_ListPipelineStepRuns_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs/wfr-a/steps", "", projectA))
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestTenantIsolation_ListPipelineStepRuns_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs/wfr-a/steps", "", projectB))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

// handleGetPipelineRunGraph tenant isolation.

func TestTenantIsolation_GetPipelineRunGraph_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs/wfr-a/graph", "", projectA))
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestTenantIsolation_GetPipelineRunGraph_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs/wfr-a/graph", "", projectB))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

// handleGetPipelineRunExplain tenant isolation.

func TestTenantIsolation_GetPipelineRunExplain_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs/wfr-a/explain", "", projectA))
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestTenantIsolation_GetPipelineRunExplain_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs/wfr-a/explain", "", projectB))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

// handleGetPipelineRunTimeline tenant isolation.

func TestTenantIsolation_GetPipelineRunTimeline_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs/wfr-a/timeline", "", projectA))
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestTenantIsolation_GetPipelineRunTimeline_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs/wfr-a/timeline", "", projectB))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

// handleRetryPipelineRun tenant isolation.

func TestTenantIsolation_RetryPipelineRun_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wfr-a-failed/retry", "", projectA))
	require.Equal(t, http.StatusCreated,

		w.Code)
}

func TestTenantIsolation_RetryPipelineRun_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wfr-a-failed/retry", "", projectB))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

// handleRetryPipelineStep tenant isolation.

func TestTenantIsolation_RetryPipelineStep_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wfr-a-failed/steps/step-one/retry", "", projectA))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)
}

func TestTenantIsolation_RetryPipelineStep_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wfr-a-failed/steps/step-one/retry", "", projectB))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

// handleReplayPipelineSubtree tenant isolation.

func TestTenantIsolation_ReplayPipelineSubtree_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wfr-a-failed/steps/step-one/replay-subtree", "", projectA))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)
}

func TestTenantIsolation_ReplayPipelineSubtree_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wfr-a-failed/steps/step-one/replay-subtree", "", projectB))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

// handleForceCompletePipelineStep tenant isolation.

func TestTenantIsolation_ForceCompletePipelineStep_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wfr-a/steps/step-one/force-complete", `{"result":{}}`, projectA))
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestTenantIsolation_ForceCompletePipelineStep_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wfr-a/steps/step-one/force-complete", `{"result":{}}`, projectB))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

// handleBulkReplayPipelineRuns tenant isolation.

func TestTenantIsolation_BulkReplayPipelineRuns_OwnProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	body := `{"pipeline_run_ids":["wfr-a-failed"]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/bulk-replay", body, projectA))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(),
		&resp))
	require.Equal(t, 1, int(mustBe[float64](t, resp["replayed"])))
}

func TestTenantIsolation_BulkReplayPipelineRuns_CrossProject(t *testing.T) {
	t.Parallel()
	ms := newPipelineRunIsolationStore()
	srv := newPipelineRunTestServerWithCallback(t, ms)

	// Project B tries to replay wfr-a-failed (owned by project A).
	body := `{"pipeline_run_ids":["wfr-a-failed"]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/bulk-replay", body, projectB))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(),
		&resp))
	require.Equal(t, 0, int(mustBe[float64](t, resp["replayed"])))

	// Cross-project run should NOT be replayed.
}
