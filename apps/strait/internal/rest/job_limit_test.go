package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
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

			srv.ServeHTTP(rec, authedProjectRequest(http.MethodPost, "/v2/jobs/",
				`{"project_id":"proj-1","name":"Job","slug":"job","endpoint_url":"https://example.com"}`, "proj-1"))

			require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
			assert.Equal(t, 1, created)
			assert.Equal(t, tc.counted, limitedJobCreatesOf(ms))
		})
	}
}

// A request that changes the settings bars the old ones from the cache before it commits.
// A create meanwhile can read only the old ones, so it must not conclude that there is no
// limit, nor fail: it goes on as one that has a limit and reads the settings under the lock.
func TestJobLimitWhileItsSettingsChange_USE164(t *testing.T) {
	t.Parallel()
	client := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = client.Close() })
	quota := &store.ProjectQuota{CacheVersion: 1}
	srv := &Server{quotaCache: newQuotaCache(time.Minute, func(context.Context, string) (*store.ProjectQuota, error) {
		return quota, nil
	}, apiCacheDeps{Redis: client})}

	srv.quotaCache.InvalidateWithVersion("project", 2)
	during, err := srv.hasJobLimit(t.Context(), "project")
	require.NoError(t, err)
	quota = &store.ProjectQuota{CacheVersion: 2}
	after, err := srv.hasJobLimit(t.Context(), "project")
	require.NoError(t, err)

	assert.True(t, during)
	assert.False(t, after)
}
