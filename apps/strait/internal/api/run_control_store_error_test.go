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

// A conflict tells the caller the run cannot make the move, so clients do not send it again. A database
// that failed says nothing about the run (REST-515, and REST-516 for a restart and a pipeline run).
func TestRunControls_DatabaseFailureIsNotAConflict_REST515_REST516(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, method, path string
		status             domain.RunStateName
	}{
		{"cancel", http.MethodDelete, "/v1/runs/run-1", domain.RunStateRunning},
		{"pause", http.MethodPost, "/v1/runs/run-1/pause", domain.RunStateRunning},
		{"resume", http.MethodPost, "/v1/runs/run-1/resume", domain.RunStatePaused},
		{"restart", http.MethodPost, "/v1/runs/run-1/restart", domain.RunStateRunning},
		{"pause a pipeline run", http.MethodPost, "/v1/pipeline-runs/run-1/pause", domain.RunStateRunning},
	} {
		for _, answer := range []struct {
			name     string
			run, pip error
			want     int
		}{
			{"database failure", errors.New("connection reset by peer"), errors.New("connection reset by peer"), http.StatusInternalServerError},
			{"another state", store.ErrRunConflict, store.ErrPipelineRunStatusConflict, http.StatusConflict},
			{"gone", store.ErrRunNotFound, store.ErrPipelineRunNotFound, http.StatusNotFound},
		} {
			t.Run(tc.name+"/"+answer.name, func(t *testing.T) {
				t.Parallel()
				ms := &APIStoreMock{
					GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
						return &domain.JobRun{ID: id, JobID: "job-1", ProjectID: "proj-1", Status: tc.status, Attempt: 1}, nil
					},
					UpdateRunStatusScopedFunc: func(context.Context, store.TenantScope, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
						return fmt.Errorf("update run status: %w", answer.run)
					},
					GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
						return &domain.PipelineRun{ID: id, PipelineID: "pipeline-1", ProjectID: "proj-1", Status: domain.WfStatusRunning}, nil
					},
					UpdatePipelineRunStatusScopedFunc: func(context.Context, store.ProjectScope, string, domain.PipelineRunStatus, domain.PipelineRunStatus, map[string]any) error {
						return fmt.Errorf("update pipeline run status: %w", answer.pip)
					},
				}
				srv := newTestServer(t, ms, &mockQueue{}, nil)
				rec := httptest.NewRecorder()
				srv.ServeHTTP(rec, authedProjectRequest(tc.method, tc.path, "{}", "proj-1"))
				assert.Equal(t, answer.want, rec.Code, rec.Body.String())
				assert.NotContains(t, rec.Body.String(), "connection reset")
			})
		}
	}
}
