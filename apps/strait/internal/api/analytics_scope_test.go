package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func analyticsGETPaths(t *testing.T, srv *Server) []string {
	t.Helper()
	var paths []string
	err := chi.Walk(srv.router, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		if method == http.MethodGet && strings.HasPrefix(route, "/v1/analytics/") {
			concrete := route
			for {
				i := strings.Index(concrete, "{")
				if i < 0 {
					break
				}
				j := strings.Index(concrete[i:], "}")
				concrete = concrete[:i] + "sample" + concrete[i+j+1:]
			}
			paths = append(paths, strings.TrimSuffix(concrete, "/*"))
		}
		return nil
	})
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	return paths
}

func TestINS030_EnvironmentScopedKeyCannotReadAnalytics(t *testing.T) {
	t.Parallel()

	t.Run("INS-030 an environment-scoped key is refused on every analytics route", func(t *testing.T) {
		t.Parallel()
		// An empty AnalyticsStoreMock panics on any call, so a refused request
		// that still reached a store would fail the test.
		srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
		paths := analyticsGETPaths(t, srv)
		require.GreaterOrEqual(t, len(paths), 25, "every analytics route is walked")

		for _, path := range paths {
			req := apiKeyRequest(http.MethodGet, analyticsURL(strings.TrimPrefix(path, "/v1/analytics/"), validFrom(), validTo()), "", "proj-1")
			req = req.WithContext(context.WithValue(req.Context(), ctxEnvironmentIDKey, "env-prod"))
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			assert.Equal(t, http.StatusForbidden, w.Code, path)
			assert.Contains(t, w.Body.String(), "project-wide key", path)
		}
	})

	t.Run("INS-030 a project-wide key still reaches analytics", func(t *testing.T) {
		t.Parallel()
		as := &AnalyticsStoreMock{
			GetRunSummaryFunc: func(_ context.Context, _ string, _, _ time.Time) (*store.RunSummary, error) {
				return &store.RunSummary{}, nil
			},
		}
		srv := newTestServerWithAnalytics(t, &APIStoreMock{}, as, &mockQueue{})
		req := apiKeyRequest(http.MethodGet, analyticsURL("runs/summary", validFrom(), validTo()), "", "proj-1")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		assert.Equal(t, http.StatusOK, w.Code)
	})
}

func TestINS028_AnalyticsReadsOnlyTheCallerProject(t *testing.T) {
	t.Parallel()

	t.Run("INS-028 project A reads only project A analytics", func(t *testing.T) {
		t.Parallel()
		var seen []string
		as := &AnalyticsStoreMock{
			GetRunSummaryFunc: func(_ context.Context, projectID string, _, _ time.Time) (*store.RunSummary, error) {
				seen = append(seen, projectID)
				return &store.RunSummary{}, nil
			},
			GetRunTimelineFunc: func(_ context.Context, projectID string, _, _ time.Time, _ string) ([]store.RunTimelineBucket, error) {
				seen = append(seen, projectID)
				return nil, nil
			},
		}
		srv := newTestServerWithAnalytics(t, &APIStoreMock{}, as, &mockQueue{})
		for _, path := range []string{"runs/summary", "runs/timeline"} {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, apiKeyRequest(http.MethodGet, analyticsURL(path, validFrom(), validTo()), "", "proj-a"))
			require.Equal(t, http.StatusOK, w.Code)
		}
		assert.Equal(t, []string{"proj-a", "proj-a"}, seen)
	})
}

func TestINS021_UnknownTimeBucketIsATypedError(t *testing.T) {
	t.Parallel()

	t.Run("INS-021 an unknown bucket is refused with a 400 before any query", func(t *testing.T) {
		t.Parallel()
		srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
		for _, path := range []string{"runs/timeline", "jobs/job-1/history", "workflows/completion-rates", "webhooks/endpoint-health", "events/volume"} {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, apiKeyRequest(http.MethodGet, analyticsURL(path, validFrom(), validTo(), "bucket", "week"), "", "proj-1"))
			assert.Equal(t, http.StatusBadRequest, w.Code, path)
			assert.Contains(t, w.Body.String(), "bucket must be 'hour' or 'day'", path)
		}
	})

	t.Run("INS-021 an omitted bucket defaults to day", func(t *testing.T) {
		t.Parallel()
		var got string
		as := &AnalyticsStoreMock{
			GetRunTimelineFunc: func(_ context.Context, _ string, _, _ time.Time, bucket string) ([]store.RunTimelineBucket, error) {
				got = bucket
				return nil, nil
			},
		}
		srv := newTestServerWithAnalytics(t, &APIStoreMock{}, as, &mockQueue{})
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, apiKeyRequest(http.MethodGet, analyticsURL("runs/timeline", validFrom(), validTo()), "", "proj-1"))
		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, "day", got)
	})
}

func TestINS052_JobHealthForA24HourWindow(t *testing.T) {
	t.Parallel()

	t.Run("INS-052 the 1d window reads the last 24 hours and returns the job stats", func(t *testing.T) {
		t.Parallel()
		var since time.Time
		ms := &APIStoreMock{
			GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
				return &domain.Job{ID: id, ProjectID: "proj-aaa"}, nil
			},
			GetJobHealthStatsFunc: func(_ context.Context, _ string, s time.Time) (*store.JobHealthStats, error) {
				since = s
				return &store.JobHealthStats{TotalRuns: 10, SuccessRate: 80, P95DurationSecs: 9.55, P99DurationSecs: 9.91}, nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")

		out, err := srv.handleGetJobHealth(ctx, &GetJobHealthInput{JobID: "job-1", Window: "1d"})
		require.NoError(t, err)
		assert.WithinDuration(t, time.Now().Add(-24*time.Hour), since, time.Minute)
		assert.Equal(t, "1d", out.Body.Window)
		assert.Equal(t, int64(10), out.Body.TotalRuns)
		assert.InDelta(t, 80.0, out.Body.SuccessRate, 1e-9)
		assert.InDelta(t, 9.55, out.Body.P95DurationSecs, 1e-9)
		assert.InDelta(t, 9.91, out.Body.P99DurationSecs, 1e-9)
	})
}
