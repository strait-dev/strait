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

// TestWorkflowConflictsAnswerAFixedMessage pins that a conflict is answered for
// the conflicts the routes know, without the text of the error, and that any
// other failure is a server error.
func TestWorkflowConflictsAnswerAFixedMessage(t *testing.T) {
	t.Parallel()

	const projectID = "project-conflict"
	resume := func(t *testing.T, path string, resumeErr error) *httptest.ResponseRecorder {
		t.Helper()
		ms := &APIStoreMock{
			GetWorkflowRunFunc: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
				return &domain.WorkflowRun{ID: id, WorkflowID: "wf-1", ProjectID: projectID, Status: domain.WfStatusPaused}, nil
			},
			GetStepRunByWorkflowRunAndRefFunc: func(context.Context, string, string) (*domain.WorkflowStepRun, error) {
				return &domain.WorkflowStepRun{ID: "sr-1", StepRef: "a", Status: domain.StepFailed}, nil
			},
		}
		callback := &mockWorkflowTrigger{resumeWorkflowFn: func(context.Context, string) error { return resumeErr }}
		srv := newWorkflowTestServerWithCallback(t, ms, &mockQueue{}, nil, callback, callback)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, authedProjectRequest(http.MethodPost, path, "", projectID))
		return rec
	}

	for _, path := range []string{"/v1/workflow-runs/wfr-1/resume", "/v1/workflow-runs/wfr-1/steps/a/retry"} {
		for name, conflict := range map[string]error{
			"the run is no longer paused": fmt.Errorf("%w: wfr-1", domain.ErrWorkflowRunNotPaused),
			"another writer moved it":     fmt.Errorf("resume workflow run: %w: id wfr-1", store.ErrWorkflowRunStatusConflict),
		} {
			t.Run("REST-253 "+name+": "+path, func(t *testing.T) {
				t.Parallel()

				rec := resume(t, path, conflict)

				assert.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
				assert.Contains(t, rec.Body.String(), `"workflow run is not paused"`)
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
			GetWorkflowFunc: func(_ context.Context, id string) (*domain.Workflow, error) {
				return &domain.Workflow{ID: id, ProjectID: projectID, Enabled: true, Version: 1}, nil
			},
			ListStepsByWorkflowVersionFunc: func(context.Context, string, int) ([]domain.WorkflowStep, error) {
				return []domain.WorkflowStep{{StepRef: "a"}}, nil
			},
			GetWorkflowPolicyByProjectFunc: func(context.Context, string) (*domain.WorkflowPolicy, error) {
				return nil, errors.New("connection reset by peer")
			},
		}
		srv := newWorkflowTestServer(t, ms, &mockQueue{}, nil, &mockWorkflowTrigger{})
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, authedProjectRequest(method, path, body, projectID))
		return rec
	}
	create := `{"project_id":"` + projectID + `","name":"w","slug":"w","steps":[{"step_ref":"a","step_type":"wait_for_event","event_key":"k"}]}`
	for _, tc := range []struct{ name, method, path, body string }{
		{"create", http.MethodPost, "/v1/workflows", create},
		{"trigger", http.MethodPost, "/v1/workflows/wf-1/trigger", `{}`},
	} {
		t.Run("REST-255 a policy that cannot be read is a server error: "+tc.name, func(t *testing.T) {
			t.Parallel()

			rec := policyFails(t, tc.method, tc.path, tc.body)

			assert.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
			assert.NotContains(t, rec.Body.String(), "connection reset")
		})
	}
}
