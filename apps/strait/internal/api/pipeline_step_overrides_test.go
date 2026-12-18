package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// PIPE-267: every route that starts or plans a run with step overrides answers 400 with the name of the step when they
// turn off a step that a condition reads.
func TestPIPE267_TurningOffAStepThatAConditionReadsIsABadRequest(t *testing.T) {
	t.Parallel()
	const why = `the condition of step "ship" reads step "lint", which is turned off`
	refused := fmt.Errorf("apply step overrides: %w: %s", domain.ErrStepOverrideRefused, why)
	trigger := &mockPipelineTrigger{
		triggerPipelineFn: func(context.Context, string, string, json.RawMessage, string, []domain.StepOverride) (*domain.PipelineRun, error) {
			return nil, refused
		},
		retryPipelineRunFn: func(context.Context, string) (*domain.PipelineRun, error) { return nil, refused },
		retryFromStepFn:    func(context.Context, string, string) (*domain.PipelineRun, error) { return nil, refused },
	}
	steps := []domain.PipelineStep{
		{StepRef: "lint"},
		{StepRef: "ship", DependsOn: []string{"lint"}, Condition: json.RawMessage(`{"type":"step_status","step_ref":"lint","status":"completed"}`)},
	}
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ProjectID: "proj-1", ID: id, Enabled: true, Version: 1}, nil
		},
		ListStepsByPipelineVersionFunc: func(context.Context, string, int) ([]domain.PipelineStep, error) { return steps, nil },
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: id, ProjectID: "proj-1", PipelineID: "wf-1", PipelineVersion: 1, Status: domain.WfStatusFailed}, nil
		},
		GetStepRunByPipelineRunAndRefFunc: func(_ context.Context, run, ref string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: run, StepRef: ref, Status: domain.StepFailed}, nil
		},
	}
	const overrides = `"step_overrides":[{"step_ref":"lint","enabled":false}]`
	for path, body := range map[string]string{
		"/v1/pipelines/wf-1/trigger":                       `{"project_id":"proj-1",` + overrides + `}`,
		"/v1/pipelines/wf-1/plan":                          `{` + overrides + `}`,
		"/v1/pipeline-runs/wr-1/retry":                     "",
		"/v1/pipeline-runs/wr-1/steps/ship/retry":          "",
		"/v1/pipeline-runs/wr-1/steps/ship/replay-subtree": "",
	} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, trigger)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodPost, path, body))
			require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
			var answer map[string]any
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &answer))
			assert.Contains(t, fmt.Sprint(answer), why)
		})
	}
}
