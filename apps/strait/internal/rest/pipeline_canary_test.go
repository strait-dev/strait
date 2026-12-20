package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func activeCanary(pipelineID string) *domain.CanaryDeployment {
	return &domain.CanaryDeployment{
		ID:            "canary-1",
		PipelineID:    pipelineID,
		ProjectID:     "proj-1",
		SourceVersion: 1,
		TargetVersion: 2,
		TrafficPct:    50,
		Status:        "active",
		CreatedAt:     time.Now(),
		UpdatedAt:     time.Now(),
	}
}

func TestHandleUpdateCanaryDeployment_CompletesAt100Pct(t *testing.T) {
	t.Parallel()

	var completeCalledWith string
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1", Name: "Pipeline", Slug: "pipeline", Version: 2}, nil
		},
		GetActiveCanaryDeploymentFunc: func(_ context.Context, _ store.ProjectScope, pipelineID string) (*domain.CanaryDeployment, error) {
			return activeCanary(pipelineID), nil
		},
		UpdateCanaryDeploymentTrafficFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ int) error {
			return nil
		},
		CompleteCanaryDeploymentFunc: func(_ context.Context, _ store.ProjectScope, _ string, status string) error {
			completeCalledWith = status
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v2/pipelines/wf-1/canary", `{"traffic_pct":100}`, "proj-1"))

	require.Equal(t, http.StatusOK, w.Code, "expected 200 OK, body: %s", w.Body.String())

	var resp domain.CanaryDeployment
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	assert.NotEmpty(t, resp.ID, "response body must not be null or empty")
	assert.Equal(t, "completed", resp.Status)
	assert.Equal(t, 100, resp.TrafficPct)
	assert.Equal(t, "completed", completeCalledWith, "CompleteCanaryDeployment must be called with status 'completed'")
}

func TestHandleUpdateCanaryDeployment_PartialUpdate(t *testing.T) {
	t.Parallel()

	var completeCalled bool
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1", Name: "Pipeline", Slug: "pipeline", Version: 2}, nil
		},
		GetActiveCanaryDeploymentFunc: func(_ context.Context, _ store.ProjectScope, pipelineID string) (*domain.CanaryDeployment, error) {
			return activeCanary(pipelineID), nil
		},
		UpdateCanaryDeploymentTrafficFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ int) error {
			return nil
		},
		CompleteCanaryDeploymentFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ string) error {
			completeCalled = true
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v2/pipelines/wf-1/canary", `{"traffic_pct":50}`, "proj-1"))

	require.Equal(t, http.StatusOK, w.Code, "expected 200 OK, body: %s", w.Body.String())

	var resp domain.CanaryDeployment
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	assert.Equal(t, "active", resp.Status)
	assert.Equal(t, 50, resp.TrafficPct)
	assert.False(t, completeCalled, "CompleteCanaryDeployment must not be called when traffic_pct < 100")
}

func TestHandleUpdateCanaryDeployment_NotFound(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1", Name: "Pipeline", Slug: "pipeline", Version: 2}, nil
		},
		GetActiveCanaryDeploymentFunc: func(_ context.Context, _ store.ProjectScope, _ string) (*domain.CanaryDeployment, error) {
			return nil, store.ErrCanaryNotFound
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v2/pipelines/wf-1/canary", `{"traffic_pct":50}`, "proj-1"))

	require.Equal(t, http.StatusNotFound, w.Code)
	assert.Contains(t, w.Body.String(), "no active canary deployment")
}
