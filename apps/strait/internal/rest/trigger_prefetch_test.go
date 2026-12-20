package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/pubsub"
	"strait/internal/store"
)

const prefetchTestJob = "01920000-0000-7000-8000-0000000000aa"

// What decides a person's trigger is read from the shared cache in one round trip, on every
// request.
func TestTriggerPrefetch_Person(t *testing.T) {
	t.Parallel()
	issuer := newSessIssuer(t)

	setup := func(t *testing.T) (log *tripLog, ms *APIStoreMock, srv *Server, trigger func() *httptest.ResponseRecorder) {
		t.Helper()
		client, err := pubsub.NewRedisClient("redis://"+miniredis.RunT(t).Addr(), "", nil, pubsub.RedisPoolOptions{PoolSize: 8})
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })
		asInProductionUnhurried(client)
		log = &tripLog{}
		client.AddHook(log)
		ms = sessStore()
		ms.GetJobFunc = func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, ProjectID: sessTestProject, Enabled: true, Version: 1, TimeoutSecs: 30, CacheVersion: 1}, nil
		}
		ms.GetProjectQuotaFunc = func(_ context.Context, scope store.ProjectScope) (*store.ProjectQuota, error) {
			return &store.ProjectQuota{ProjectID: scope.ProjectID(), RateLimitRequests: 1000, RateLimitWindowSecs: 60, CacheVersion: 1}, nil
		}
		ms.ListJobDependenciesFunc = func(context.Context, string, int, *domain.PageCursor) ([]domain.JobDependency, error) {
			return nil, nil
		}
		srv = NewServer(ServerDeps{
			Config: &config.Config{
				InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey,
				SessionJWKSURL: issuer.server.URL, SessionIssuer: "https://dashboard.test", SessionAudience: "strait-session",
				PermissionCacheTTL: time.Minute, ProjectQuotaCacheTTL: time.Minute, JobCacheTTL: time.Minute, JobDepsCacheTTL: time.Minute,
				TriggerRateLimitRequests: 1000, TriggerRateLimitWindow: time.Minute,
			},
			Store: ms, Queue: &mockQueue{}, RedisClient: client,
		})
		closeOnCleanup(t, srv)
		token := issuer.token(t, time.Now())
		trigger = func() *httptest.ResponseRecorder {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, sessRequest(token, http.MethodPost, "/v2/jobs/"+public(domain.IDPrefixJob, prefetchTestJob)+"/trigger", `{"payload":{}}`))
			return w
		}
		first := trigger()
		require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
		log.reset()
		return log, ms, srv, trigger
	}
	// reads returns the trips that read a cache entry.
	reads := func(log *tripLog) []trip {
		return slices.DeleteFunc(log.requests(), func(sent trip) bool {
			return !slices.ContainsFunc(sent, func(cmd string) bool { return strings.HasPrefix(cmd, "get strait:cache:") })
		})
	}

	t.Run("RUNS-432 a person's trigger reads the permissions, the quota and the dependencies in one pipeline", func(t *testing.T) {
		t.Parallel()
		log, _, _, trigger := setup(t)

		w := trigger()

		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		sent := reads(log)
		require.Len(t, sent, 1, "%v", sent)
		assert.Equal(t, trip{
			"get strait:cache:permission:" + sessTestProject + "\x00" + sessTestUser,
			quotaEntry(sessTestProject),
			"get strait:cache:api_job_dependencies:" + jobDepsCacheKeyString(triggerDependenciesKey(prefetchTestJob)),
		}, sent[0])
	})

	t.Run("RUNS-433 a permission removed by any server holds for the next trigger", func(t *testing.T) {
		t.Parallel()
		_, ms, srv, trigger := setup(t)
		ms.GetUserPermissionsFunc = func(context.Context, string, string) ([]string, error) {
			return []string{domain.PermissionJobsRead}, nil
		}
		// The barrier of another server: this one gets no message.
		require.NoError(t, srv.permCache.barShared(t.Context(), srv.permCache.key(sessTestProject, sessTestUser), time.Now().UnixNano()))

		w := trigger()

		assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
	})

	t.Run("RUNS-434 a dependency added by any server holds for the next trigger", func(t *testing.T) {
		t.Parallel()
		_, ms, srv, trigger := setup(t)
		var asked atomic.Int64
		ms.ListJobDependenciesFunc = func(context.Context, string, int, *domain.PageCursor) ([]domain.JobDependency, error) {
			asked.Add(1)
			return []domain.JobDependency{{ID: "dep-1", JobID: prefetchTestJob, CacheVersion: time.Now().Add(time.Hour).UnixNano()}}, nil
		}
		ms.AreJobDependenciesSatisfiedFunc = func(context.Context, *domain.JobRun) (bool, error) { return true, nil }
		srv.jobDependencyCache.InvalidateJob(t.Context(), prefetchTestJob)

		w := trigger()

		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		assert.Equal(t, int64(1), asked.Load(), "the dependencies are read again")
	})

	t.Run("RUNS-435 a pipeline that fails is answered by the ordinary reads", func(t *testing.T) {
		t.Parallel()
		log, _, _, trigger := setup(t)
		permissions := "get strait:cache:permission:" + sessTestProject + "\x00" + sessTestUser
		log.failPipelineOf.Store(&permissions)

		w := trigger()

		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		assert.Nil(t, log.failPipelineOf.Load(), "the pipeline was sent")
		assert.Greater(t, len(reads(log)), 1)
	})
}

func TestTriggeredJobID(t *testing.T) {
	t.Parallel()
	job := publicid.Encode(domain.IDPrefixJob, prefetchTestJob)
	for _, c := range []struct {
		method, path string
		ok           bool
	}{
		{http.MethodPost, "/v2/jobs/" + job + "/trigger", true},
		{http.MethodPost, "/v2/jobs/" + job + "/trigger/", true},
		{http.MethodPost, "/v2/jobs/" + prefetchTestJob + "/trigger", false},
		{http.MethodPost, "/v2/jobs/" + job + "/bulk-trigger", true},
		{http.MethodGet, "/v2/jobs/" + job + "/trigger", false},
		{http.MethodPost, "/v2/jobs/" + job + "/trigger/other", false},
		{http.MethodPost, "/v2/jobs/not-an-id/trigger", false},
		{http.MethodPost, "/v2/pipelines/" + job + "/trigger", false},
	} {
		id, ok := triggeredJobID(httptest.NewRequestWithContext(t.Context(), c.method, c.path, nil))
		assert.Equal(t, c.ok, ok, "%s %s", c.method, c.path)
		if c.ok {
			assert.Equal(t, prefetchTestJob, id)
		}
	}
}
