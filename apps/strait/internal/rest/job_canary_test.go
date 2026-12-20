package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

type jobCanaryMock struct {
	*APIStoreMock

	created []domain.CanaryDeployment
}

func (m *jobCanaryMock) CreateJobCanary(_ context.Context, _ store.ProjectScope, canary *domain.CanaryDeployment) error {
	m.created = append(m.created, *canary)
	return nil
}

func (m *jobCanaryMock) GetLatestJobCanary(context.Context, store.ProjectScope, string) (*domain.CanaryDeployment, error) {
	return nil, store.ErrCanaryNotFound
}

func (m *jobCanaryMock) SetJobCanaryTraffic(context.Context, store.ProjectScope, string, int) (*domain.CanaryDeployment, error) {
	return nil, store.ErrCanaryNotFound
}

func (m *jobCanaryMock) RollBackJobCanary(context.Context, store.ProjectScope, string) (*domain.CanaryDeployment, error) {
	return nil, store.ErrCanaryNotFound
}

func TestJobCanaryAPI(t *testing.T) {
	t.Parallel()
	const projectID = "019c2f0e-0000-7000-8000-000000000001"

	serve := func(t *testing.T, method, path, body, caller string) (*httptest.ResponseRecorder, *jobCanaryMock) {
		t.Helper()
		mock := &jobCanaryMock{APIStoreMock: &APIStoreMock{
			GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
				return &domain.Job{ID: id, ProjectID: projectID, Version: 3}, nil
			},
		}}
		srv := newTestServer(t, mock, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(method, path, body, caller))
		return w, mock
	}

	create := []struct {
		name string
		body string
		want int
	}{
		{name: "the current version against an older one", body: `{"source_version":2,"target_version":3,"traffic_pct":10}`, want: http.StatusCreated},
		{name: "one version twice", body: `{"source_version":3,"target_version":3,"traffic_pct":10}`, want: http.StatusBadRequest},
		{name: "a target that is not current", body: `{"source_version":1,"target_version":2,"traffic_pct":10}`, want: http.StatusBadRequest},
		{name: "more than 100 percent", body: `{"source_version":2,"target_version":3,"traffic_pct":101}`, want: http.StatusUnprocessableEntity},
		{name: "a negative percent", body: `{"source_version":2,"target_version":3,"traffic_pct":-1}`, want: http.StatusUnprocessableEntity},
	}
	for _, tt := range create {
		t.Run("create with "+tt.name, func(t *testing.T) {
			t.Parallel()

			w, mock := serve(t, http.MethodPost, "/v2/jobs/job-1/canary", tt.body, projectID)

			require.Equal(t, tt.want, w.Code, w.Body.String())
			assert.Equal(t, tt.want == http.StatusCreated, len(mock.created) == 1)
		})
	}

	t.Run("a job of another project is not found", func(t *testing.T) {
		t.Parallel()

		w, mock := serve(t, http.MethodPost, "/v2/jobs/job-1/canary",
			`{"source_version":2,"target_version":3,"traffic_pct":10}`, "019c2f0e-0000-7000-8000-000000000002")

		assert.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
		assert.Empty(t, mock.created)
	})

	t.Run("a job with no canary answers 404", func(t *testing.T) {
		t.Parallel()
		for _, call := range []struct{ method, path, body string }{
			{http.MethodGet, "/v2/jobs/job-1/canary", ""},
			{http.MethodPatch, "/v2/jobs/job-1/canary", `{"traffic_pct":50}`},
			{http.MethodPost, "/v2/jobs/job-1/canary/rollback", ""},
		} {
			w, _ := serve(t, call.method, call.path, call.body, projectID)
			assert.Equal(t, http.StatusNotFound, w.Code, call.method+" "+call.path+" "+w.Body.String())
		}
	})
}
