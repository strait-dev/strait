package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	"strait/internal/store"
)

// TestPipelineRunOfAnotherProjectIsNotFound_PIPE068 holds that every route of a pipeline run serves the project that
// owns it and answers another one as if there was no run.
func TestPipelineRunOfAnotherProjectIsNotFound_PIPE068(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: id, ProjectID: projectA, PipelineID: "wf-a", PipelineVersion: 1, Status: domain.WfStatusRunning}, nil
		},
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: projectA, Version: 1}, nil
		},
		ListStepRunsByPipelineRunFunc: func(context.Context, string, int, *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return nil, nil
		},
		ListStepsByPipelineVersionFunc: func(context.Context, string, int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{ID: "step-1", StepRef: "step-one", PipelineID: "wf-a"}}, nil
		},
		ListPipelineStepDecisionsFunc: func(context.Context, store.TenantScope, string, string, string, int, *domain.PageCursor) ([]domain.PipelineStepDecision, error) {
			return nil, nil
		},
		GetStepRunByPipelineRunAndRefFunc: func(_ context.Context, runID, ref string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: runID, StepRef: ref, Status: domain.StepRunning}, nil
		},
	}
	for name, route := range map[string]struct{ method, suffix, body string }{
		"read":            {http.MethodGet, "", ""},
		"steps":           {http.MethodGet, "/steps", ""},
		"step decisions":  {http.MethodGet, "/step-decisions", ""},
		"graph":           {http.MethodGet, "/graph", ""},
		"timeline":        {http.MethodGet, "/timeline", ""},
		"cancel":          {http.MethodPost, "/cancel", ""},
		"pause":           {http.MethodPost, "/pause", ""},
		"resume":          {http.MethodPost, "/resume", ""},
		"replay":          {http.MethodPost, "/replay", `{"from":"unfinished"}`},
		"skip a step":     {http.MethodPost, "/steps/step-one/skip", `{"reason":"test"}`},
		"complete a step": {http.MethodPost, "/steps/step-one/force-complete", `{"result":{}}`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := &envStartFixture{store: ms}
			engine := &mockPipelineTrigger{}
			f.srv = newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, engine, engine)
			f.srv.runControls = reachingControls{f}
			send := func(project string) *httptest.ResponseRecorder {
				w := httptest.NewRecorder()
				f.srv.ServeHTTP(w, authedProjectRequest(route.method, "/v2/runs/wfr-a"+route.suffix, route.body, project))
				return w
			}

			own, other := send(projectA), send(projectB)

			assert.Less(t, own.Code, http.StatusMultipleChoices, own.Body.String())
			assert.Equal(t, http.StatusNotFound, other.Code, other.Body.String())
		})
	}
}
