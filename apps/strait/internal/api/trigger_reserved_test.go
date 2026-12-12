package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// A schedule recognizes its fires by the source, tags and key it writes, so no
// caller may write them.
func TestTrigger_RefusesWhatASchedulerWrites(t *testing.T) {
	t.Parallel()

	newServer := func(t *testing.T) (*Server, *int) {
		t.Helper()
		started := 0
		ms := &APIStoreMock{
			GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
				return &domain.Job{ID: id, ProjectID: "proj-1", Enabled: true}, nil
			},
			GetWorkflowFunc: func(_ context.Context, id string) (*domain.Workflow, error) {
				return &domain.Workflow{ID: id, ProjectID: "proj-1", Enabled: true}, nil
			},
		}
		engine := &mockWorkflowTrigger{triggerWorkflowFn: func(context.Context, string, string, json.RawMessage, string, []domain.StepOverride) (*domain.WorkflowRun, error) {
			started++
			return &domain.WorkflowRun{ID: "wr-1"}, nil
		}}
		queue := &mockQueue{enqueueFn: func(context.Context, *domain.JobRun) error {
			started++
			return nil
		}}
		return newTestServerWithWorkflowEngine(t, ms, queue, engine), &started
	}

	for _, tc := range []struct {
		name   string
		path   string
		body   string
		header string
	}{
		{name: "a workflow trigger claiming to be cron", path: "/v1/workflows/wf-1/trigger", body: `{"triggered_by":"cron"}`},
		{name: "a workflow trigger with a fire key tag", path: "/v1/workflows/wf-1/trigger", body: `{"tags":{"cron_fire_key":"schedule:wf-1:x"}}`},
		{name: "a job trigger with a schedule tag", path: "/v1/jobs/job-1/trigger", body: `{"tags":{"cron_catch_up":"true"}}`},
		{name: "a job trigger with a schedule key", path: "/v1/jobs/job-1/trigger", body: `{}`, header: "schedule:job-1:2026-01-01T00:00:00Z"},
		{name: "a bulk item with a schedule key", path: "/v1/jobs/job-1/trigger/bulk", body: `{"items":[{"idempotency_key":"schedule:job-1:x"}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv, started := newServer(t)
			req := authedRequest(http.MethodPost, tc.path, tc.body)
			if tc.header != "" {
				req.Header.Set("Idempotency-Key", tc.header)
			}
			w := httptest.NewRecorder()

			srv.ServeHTTP(w, req)

			require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), "reserved")
			assert.Zero(t, *started)
		})
	}
}

func TestWorkflowRunLimit_IsAConflict(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetWorkflowFunc: func(_ context.Context, id string) (*domain.Workflow, error) {
			return &domain.Workflow{ID: id, ProjectID: "proj-1", Enabled: true, MaxConcurrentRuns: 1}, nil
		},
		GetWorkflowRunFunc: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
			return &domain.WorkflowRun{ID: id, WorkflowID: "wf-1", ProjectID: "proj-1", Status: domain.WfStatusFailed}, nil
		},
	}
	engine := &mockWorkflowTrigger{
		triggerWorkflowFn: func(context.Context, string, string, json.RawMessage, string, []domain.StepOverride) (*domain.WorkflowRun, error) {
			return nil, domain.WorkflowRunLimitReached("wf-1", 1)
		},
		retryWorkflowRunFn: func(context.Context, string) (*domain.WorkflowRun, error) {
			return nil, domain.WorkflowRunLimitReached("wf-1", 1)
		},
	}
	srv := newTestServerWithWorkflowEngine(t, ms, &mockQueue{}, engine)

	for name, path := range map[string]string{
		"a manual trigger at the limit": "/v1/workflows/wf-1/trigger",
		"a retry at the limit":          "/v1/workflow-runs/wr-1/retry",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodPost, path, `{}`))
			assert.Equal(t, http.StatusConflict, w.Code, w.Body.String())
		})
	}
}
