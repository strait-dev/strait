package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// An internal caller with no project may name jobs of several. Each project is
// written under its own scope, and an id with no job is skipped.
func TestDB008_BatchDisableByInternalCallerScopesEachProject(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	written := map[string][]string{}
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			projects := map[string]string{"job-a": "proj-a", "job-b": "proj-b", "job-c": "proj-a"}
			projectID, ok := projects[id]
			if !ok {
				return nil, store.ErrJobNotFound
			}
			return &domain.Job{ID: id, ProjectID: projectID}, nil
		},
		BatchUpdateJobsEnabledFunc: func(_ context.Context, scope store.TenantScope, ids []string, _ bool) (int64, error) {
			mu.Lock()
			defer mu.Unlock()
			written[scope.ProjectID()] = ids
			return int64(len(ids)), nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	body := `{"job_ids":["job-a","job-b","job-gone","job-c"]}`
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/jobs/bulk-disable", body))

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.JSONEq(t, `{"results":[{"id":"job-a"},{"id":"job-b"},{"id":"job-gone","error":{"code":"not_found","message":"job not found"}},{"id":"job-c"}]}`, w.Body.String())
	assert.Equal(t, map[string][]string{"proj-a": {"job-a", "job-c"}, "proj-b": {"job-b"}}, written)
}
