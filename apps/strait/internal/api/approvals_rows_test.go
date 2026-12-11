package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestApprovalActorRows(t *testing.T) {
	t.Parallel()

	t.Run("APPR-022 an API key that claims another person is recorded as the key", func(t *testing.T) {
		t.Parallel()

		var approver string
		ms := &APIStoreMock{
			GetAPIKeyByHashFunc: func(context.Context, string) (*domain.APIKey, error) {
				return &domain.APIKey{ID: "key-1", ProjectID: "proj-1", Scopes: []string{domain.ScopeWorkflowsWrite}}, nil
			},
			TouchAPIKeyLastUsedFunc: func(context.Context, string) error { return nil },
			GetWorkflowRunFunc: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
				return &domain.WorkflowRun{ID: id, ProjectID: "proj-1", Status: domain.WfStatusRunning}, nil
			},
			GetStepRunByWorkflowRunAndRefFunc: func(context.Context, string, string) (*domain.WorkflowStepRun, error) {
				return &domain.WorkflowStepRun{ID: "sr-1", StepRef: "gate", Status: domain.StepCompleted}, nil
			},
			GetWorkflowStepApprovalByStepRunIDFunc: func(context.Context, string) (*domain.WorkflowStepApproval, error) {
				return &domain.WorkflowStepApproval{ID: "approval-1", Status: domain.ApprovalStatusApproved}, nil
			},
		}
		cb := &mockWorkflowTrigger{
			approveStepFn: func(_ context.Context, _, _, who string) error {
				approver = who
				return nil
			},
		}
		srv := newWorkflowTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, cb)

		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/workflow-runs/wr-1/steps/gate/approve", nil)
		req.Header.Set("Authorization", "Bearer strait_testkey123")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Actor", "user-victim")
		req.Header.Set("X-Actor-Id", "user-victim")
		req.Header.Set("X-Actor-Email", "victim@example.com")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, "apikey:key-1", approver, "the decision is recorded for the key, never the claimed person")
	})
}
