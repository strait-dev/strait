package api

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

func TestJobsAreCountedOnlyUnderALimit(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		quota   *store.ProjectQuota
		counted int
	}{
		"a project with no settings": {nil, 0},
		"a project with no max_jobs": {&store.ProjectQuota{MaxQueuedRuns: 5}, 0},
		"a project with a max_jobs":  {&store.ProjectQuota{MaxJobs: 5}, 1},
	} {
		t.Run("USE-163 "+name, func(t *testing.T) {
			t.Parallel()
			created := 0
			ms := &APIStoreMock{
				CreateJobFunc:       func(context.Context, *domain.Job) error { created++; return nil },
				GetProjectQuotaFunc: func(context.Context, store.ProjectScope) (*store.ProjectQuota, error) { return tc.quota, nil },
			}
			srv := newTestServer(t, ms, &mockQueue{}, nil)
			rec := httptest.NewRecorder()

			srv.ServeHTTP(rec, authedProjectRequest(http.MethodPost, "/v1/jobs/",
				`{"project_id":"proj-1","name":"Job","slug":"job","endpoint_url":"https://example.com"}`, "proj-1"))

			require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
			assert.Equal(t, 1, created)
			assert.Equal(t, tc.counted, limitedJobCreatesOf(ms))
		})
	}
}
