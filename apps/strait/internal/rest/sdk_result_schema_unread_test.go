package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	"strait/internal/store"
)

// REST-536: a run whose job cannot be read ends with the result it sent. The result is not checked against the schema,
// and the work the run did is not refused for a fault of the server.
func TestREST536_AResultStandsWhenTheJobCannotBeRead(t *testing.T) {
	t.Parallel()
	var stored []domain.RunStateName
	srv := newTestServer(t, &APIStoreMock{
		GetRunFunc: func(context.Context, string) (*domain.JobRun, error) {
			return &domain.JobRun{ID: "run-1", JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateRunning}, nil
		},
		GetJobFunc: func(context.Context, string) (*domain.Job, error) { return nil, errors.New("connection reset") },
		UpdateRunStatusScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, _, to domain.RunStateName, _ map[string]any) error {
			stored = append(stored, to)
			return nil
		},
	}, &mockQueue{}, nil)

	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, sdkRequest(t, http.MethodPost, "/v2/sdk/runs/run-1/complete", "run-1", `{"result":{"name":"test"}}`))
	assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, []domain.RunStateName{domain.RunStateCompleted}, stored)
}
