package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

func newWaitingTriggerServer(t *testing.T, admit func(context.Context, store.DBTX, []*domain.JobRun) error, created *int) *Server {
	t.Helper()
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{
				ID: id, ProjectID: "proj-1", Name: "Dependent", Slug: "dependent",
				EndpointURL: "https://example.com/callback", Enabled: true, TimeoutSecs: 300, MaxAttempts: 3,
			}, nil
		},
		AreJobDependenciesSatisfiedFunc: func(context.Context, *domain.JobRun) (bool, error) { return false, nil },
		CreateRunFunc: func(context.Context, *domain.JobRun) error {
			*created++
			return nil
		},
	}
	srv := NewServer(ServerDeps{
		Config:       &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
		Store:        ms,
		Queue:        &mockQueue{},
		RunAdmission: admit,
	})
	t.Cleanup(srv.Close)
	return srv
}

// A run that waits on dependencies is stored without the queue, so the API meters it.
func TestTriggerWaitingRunUsage(t *testing.T) {
	t.Parallel()

	t.Run("USE-001 a run waiting on dependencies counts once when it is created", func(t *testing.T) {
		t.Parallel()
		var admitted []*domain.JobRun
		created := 0
		srv := newWaitingTriggerServer(t, func(_ context.Context, _ store.DBTX, runs []*domain.JobRun) error {
			admitted = append(admitted, runs...)
			return nil
		}, &created)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-123/trigger", `{}`))

		require.Equal(t, http.StatusCreated, w.Code)
		require.Len(t, admitted, 1)
		assert.Equal(t, domain.StatusWaiting, admitted[0].Status)
		assert.Equal(t, "proj-1", admitted[0].ProjectID)
		assert.Equal(t, 1, created)
	})

	t.Run("REST-088 a refused waiting run is 429 and is not stored", func(t *testing.T) {
		t.Parallel()
		created := 0
		srv := newWaitingTriggerServer(t, func(context.Context, store.DBTX, []*domain.JobRun) error {
			return &usage.OverLimitError{ProjectID: "proj-1", Kind: "runs_per_day", Limit: 5, Used: 5}
		}, &created)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-123/trigger", `{}`))

		assert.Equal(t, http.StatusTooManyRequests, w.Code)
		assert.Contains(t, w.Body.String(), "limit_exceeded")
		assert.Zero(t, created)
	})

	t.Run("REST-089 a usage outage on a waiting run is 503 and is not stored", func(t *testing.T) {
		t.Parallel()
		created := 0
		srv := newWaitingTriggerServer(t, func(context.Context, store.DBTX, []*domain.JobRun) error {
			return &usage.DegradedError{Op: "lock", Err: assert.AnError}
		}, &created)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-123/trigger", `{}`))

		assert.Equal(t, http.StatusServiceUnavailable, w.Code)
		assert.Contains(t, w.Body.String(), "service_degraded")
		assert.Zero(t, created)
	})
}
