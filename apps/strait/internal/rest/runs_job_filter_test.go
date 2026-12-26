package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// jobFilterStore records the filter that the list handler passes to the store.
type jobFilterStore struct {
	*APIStoreMock

	calls    int
	targetID string
	scoped   string
}

func (s *jobFilterStore) ListRunsOfAnyKind(_ context.Context, scope store.TenantScope, filter store.RunFilter) ([]domain.Run, error) {
	s.calls++
	s.targetID = filter.TargetID
	s.scoped = scope.ProjectID()
	return nil, nil
}

func TestHandleListRuns_TargetFilterReachesTheStore(t *testing.T) {
	t.Parallel()

	const jobID = "0192f4a0-7b1c-7d3e-9a4b-5c6d7e8f9a0b"

	t.Run("REST-206 the filter reaches the store with the caller's project", func(t *testing.T) {
		t.Parallel()
		ms := &jobFilterStore{APIStoreMock: &APIStoreMock{}}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs?target_id="+public(domain.IDPrefixJob, jobID), "", "proj-1"))

		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, jobID, ms.targetID)
		assert.Equal(t, "proj-1", ms.scoped)
	})

	t.Run("REST-206 no filter passes none", func(t *testing.T) {
		t.Parallel()
		ms := &jobFilterStore{APIStoreMock: &APIStoreMock{}}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs", "", "proj-1"))

		require.Equal(t, http.StatusOK, w.Code)
		assert.Empty(t, ms.targetID)
	})

	t.Run("REST-206 a target_id that is not an id is refused before the store", func(t *testing.T) {
		t.Parallel()
		for _, bad := range []string{"not-a-real-schedule", "01", "0192f4a0-7b1c-7d3e-9a4b-5c6d7e8f9a0b0", "urn:guid:0192f4a0-7b1c-7d3e-9a4b-5c6d7e8f9a0b", "x0192f4a0-7b1c-7d3e-9a4b-5c6d7e8f9a0bx"} {
			ms := &jobFilterStore{APIStoreMock: &APIStoreMock{}}
			srv := newTestServer(t, ms, &mockQueue{}, nil)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs?target_id="+bad, "", "proj-1"))

			assert.Equal(t, http.StatusBadRequest, w.Code, bad)
			assert.Zero(t, ms.calls, bad)
		}
	})
}

func TestOpenAPISchema_ListRunsDocumentsTheTargetFilter(t *testing.T) {
	t.Parallel()

	t.Run("REST-208 list runs names the optional target_id query parameter", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/reference/openapi.json", nil))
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
		for _, param := range spec.Paths["/v2/runs"]["get"].Parameters {
			if param.Name == "target_id" {
				found = true
				assert.Equal(t, "query", param.In)
				assert.False(t, param.Required, "the filter is optional")
			}
		}
		assert.True(t, found, "GET /v2/runs must document target_id")
	})
}
