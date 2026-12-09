package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// jobFilterStore records the job filter the list handler passes to the store.
type jobFilterStore struct {
	*APIStoreMock
	calls  int
	jobID  *string
	scoped string
}

func (s *jobFilterStore) ListRunsByProjectScoped(_ context.Context, scope store.ProjectScope, _ *domain.RunStateName, _, _, _, _, jobID *string, _ json.RawMessage, _ *domain.ExecutionMode, _ *domain.FailureReason, _ int, _ *domain.PageCursor) ([]domain.JobRun, error) {
	s.calls++
	s.jobID = jobID
	s.scoped = scope.ProjectID()
	return []domain.JobRun{}, nil
}

func TestHandleListRuns_JobIDFilterReachesTheStore(t *testing.T) {
	t.Parallel()

	const jobID = "0192f4a0-7b1c-7d3e-9a4b-5c6d7e8f9a0b"

	t.Run("REST-206 the filter reaches the store with the caller's project", func(t *testing.T) {
		t.Parallel()
		ms := &jobFilterStore{APIStoreMock: &APIStoreMock{}}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/runs?job_id="+jobID, "", "proj-1"))

		require.Equal(t, http.StatusOK, w.Code)
		require.NotNil(t, ms.jobID)
		assert.Equal(t, jobID, *ms.jobID)
		assert.Equal(t, "proj-1", ms.scoped)
	})

	t.Run("REST-206 no filter passes none", func(t *testing.T) {
		t.Parallel()
		ms := &jobFilterStore{APIStoreMock: &APIStoreMock{}}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/runs", "", "proj-1"))

		require.Equal(t, http.StatusOK, w.Code)
		assert.Nil(t, ms.jobID)
	})

	t.Run("REST-206 a job_id that is not an id is refused before the store", func(t *testing.T) {
		t.Parallel()
		for _, bad := range []string{"not-a-real-schedule", "01", "0192f4a0-7b1c-7d3e-9a4b-5c6d7e8f9a0b0", "urn:uuid:0192f4a0-7b1c-7d3e-9a4b-5c6d7e8f9a0b"} {
			ms := &jobFilterStore{APIStoreMock: &APIStoreMock{}}
			srv := newTestServer(t, ms, &mockQueue{}, nil)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/runs?job_id="+bad, "", "proj-1"))

			assert.Equal(t, http.StatusBadRequest, w.Code, bad)
			assert.Zero(t, ms.calls, bad)
		}
	})
}

func TestOpenAPISchema_ListRunsDocumentsTheJobFilter(t *testing.T) {
	t.Parallel()

	t.Run("REST-208 list runs names the optional job_id query parameter", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/reference/openapi.json", nil))
		require.Equal(t, http.StatusOK, w.Code)

		var spec struct {
			Paths map[string]map[string]struct {
				Parameters []struct {
					Name     string `json:"name"`
					In       string `json:"in"`
					Required bool   `json:"required"`
				} `json:"parameters"`
			} `json:"paths"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &spec))

		found := false
		for _, param := range spec.Paths["/v1/runs"]["get"].Parameters {
			if param.Name == "job_id" {
				found = true
				assert.Equal(t, "query", param.In)
				assert.False(t, param.Required, "an old caller sends no job_id")
			}
		}
		assert.True(t, found, "GET /v1/runs must document job_id")
	})
}
