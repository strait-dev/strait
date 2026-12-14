package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	"strait/internal/store"
)

// TestPipelineConflictsAnswerAFixedMessage pins that a conflict is answered for
// the conflicts the routes know, without the text of the error, and that any
// other failure is a server error.
func TestPipelineConflictsAnswerAFixedMessage(t *testing.T) {
	t.Parallel()

	const projectID = "project-conflict"
	resume := func(t *testing.T, path string, resumeErr error) *httptest.ResponseRecorder {
		t.Helper()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: id, PipelineID: "wf-1", ProjectID: projectID, Status: domain.WfStatusPaused}, nil
			},
			GetStepRunByPipelineRunAndRefFunc: func(context.Context, string, string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", StepRef: "a", Status: domain.StepFailed}, nil
			},
		}
		callback := &mockPipelineTrigger{resumePipelineFn: func(context.Context, string) error { return resumeErr }}
		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, callback, callback)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, authedProjectRequest(http.MethodPost, path, "", projectID))
		return rec
	}

	for _, path := range []string{"/v1/pipeline-runs/wfr-1/resume", "/v1/pipeline-runs/wfr-1/steps/a/retry"} {
		for name, conflict := range map[string]error{
			"the run is no longer paused": fmt.Errorf("%w: wfr-1", domain.ErrPipelineRunNotPaused),
			"another writer moved it":     fmt.Errorf("resume pipeline run: %w: id wfr-1", store.ErrPipelineRunStatusConflict),
		} {
			t.Run("REST-253 "+name+": "+path, func(t *testing.T) {
				t.Parallel()

				rec := resume(t, path, conflict)

				assert.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
				assert.Contains(t, rec.Body.String(), `"pipeline run is not paused"`)
			})
		}
		t.Run("REST-254 a failed resume is a server error: "+path, func(t *testing.T) {
			t.Parallel()

			rec := resume(t, path, errors.New("requeue paused job runs: connection reset by peer"))

			assert.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
			assert.NotContains(t, rec.Body.String(), "connection reset")
		})
	}

	policyFails := func(t *testing.T, method, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: projectID, Enabled: true, Version: 1}, nil
			},
			ListStepsByPipelineVersionFunc: func(context.Context, string, int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "a"}}, nil
			},
			GetPipelinePolicyByProjectFunc: func(context.Context, string) (*domain.PipelinePolicy, error) {
				return nil, errors.New("connection reset by peer")
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, &mockPipelineTrigger{})
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, authedProjectRequest(method, path, body, projectID))
		return rec
	}
	create := `{"project_id":"` + projectID + `","name":"w","slug":"w","steps":[{"step_ref":"a","step_type":"wait_for_event","event_key":"k"}]}`
	for _, tc := range []struct{ name, method, path, body string }{
		{"create", http.MethodPost, "/v1/pipelines", create},
		{"trigger", http.MethodPost, "/v1/pipelines/wf-1/trigger", `{}`},
	} {
		t.Run("REST-255 a policy that cannot be read is a server error: "+tc.name, func(t *testing.T) {
			t.Parallel()

			rec := policyFails(t, tc.method, tc.path, tc.body)

			assert.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
			assert.NotContains(t, rec.Body.String(), "connection reset")
		})
	}
}
