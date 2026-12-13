//go:build integration

package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// waitingChild triggers a pipeline whose one step is a pipeline that waits for an
// event, and returns both runs.
func (f *reopenFixture) waitingChild(t *testing.T) (parentRunID, childRunID string) {
	t.Helper()
	ctx := context.Background()
	define := func(step domain.WorkflowStep) *domain.Workflow {
		wf := testutil.MustCreateWorkflow(t, ctx, f.q, &testutil.WorkflowOpts{ProjectID: &f.project})
		step.WorkflowID = wf.ID
		require.NoError(t, f.q.CreateWorkflowStep(ctx, &step))
		require.NoError(t, f.q.CreateWorkflowVersionSnapshot(ctx, wf.ID, wf.Version))
		return wf
	}
	child := define(domain.WorkflowStep{StepRef: "wait", StepType: domain.WorkflowStepTypeWaitForEvent, EventKey: testutil.ID("go")})
	parent := define(domain.WorkflowStep{StepRef: "sub", StepType: domain.WorkflowStepTypeSubWorkflow, SubWorkflowID: child.ID})
	run, err := f.srv.workflowEngine.TriggerWorkflow(ctx, parent.ID, f.project, nil, domain.TriggerManual, nil, nil)
	require.NoError(t, err)
	require.NoError(t, f.db.Pool.QueryRow(ctx,
		`SELECT id FROM workflow_runs WHERE parent_workflow_run_id = $1`, run.ID).Scan(&childRunID))
	return run.ID, childRunID
}

func TestIntegration_WorkflowRunCancelRoutes(t *testing.T) {
	ctx := context.Background()

	for _, route := range []struct {
		name   string
		cancel func(f *reopenFixture, project, runID string) *http.Request
		reason string
	}{
		{
			name: "cancel",
			cancel: func(_ *reopenFixture, project, runID string) *http.Request {
				return authedProjectRequest(http.MethodDelete, "/v1/workflow-runs/"+runID, "", project)
			},
			reason: "canceled by user",
		},
		{
			name: "bulk cancel",
			cancel: func(_ *reopenFixture, project, runID string) *http.Request {
				return authedProjectRequest(http.MethodPost, "/v1/workflow-runs/bulk-cancel",
					`{"workflow_run_ids":["`+runID+`"]}`, project)
			},
			reason: "canceled by user (bulk)",
		},
	} {
		t.Run("PIPE-217 "+route.name+" cancels the waits of a run and tells the pipeline waiting for it", func(t *testing.T) {
			f := newReopenFixture(t)
			parent, child := f.waitingChild(t)

			w := httptest.NewRecorder()
			f.srv.ServeHTTP(w, route.cancel(f, f.project, child))

			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			canceled, err := f.q.GetWorkflowRun(ctx, child)
			require.NoError(t, err)
			assert.Equal(t, domain.WfStatusCanceled, canceled.Status)
			assert.Equal(t, route.reason, canceled.Error)
			var wait string
			require.NoError(t, f.db.Pool.QueryRow(ctx,
				`SELECT status FROM event_triggers WHERE workflow_run_id = $1`, child).Scan(&wait))
			assert.Equal(t, domain.EventTriggerStatusCanceled, wait)
			status, steps := f.status(t, parent)
			assert.Equal(t, domain.WfStatusFailed, status)
			assert.Equal(t, domain.StepFailed, steps["sub"])
		})
	}

	t.Run("PIPE-218 a bulk cancel of a pipeline and its child ends both as canceled", func(t *testing.T) {
		f := newReopenFixture(t)
		parent, child := f.waitingChild(t)

		w := httptest.NewRecorder()
		f.srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/workflow-runs/bulk-cancel",
			`{"workflow_run_ids":["`+parent+`","`+child+`"]}`, f.project))

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"canceled":2`)
		for _, id := range []string{parent, child} {
			status, _ := f.status(t, id)
			assert.Equal(t, domain.WfStatusCanceled, status)
		}
	})
}
