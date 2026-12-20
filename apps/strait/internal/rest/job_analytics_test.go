package rest

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// ownJobStore finds any job, in the project these tests call from.
func ownJobStore() *APIStoreMock {
	return &APIStoreMock{GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
		return &domain.Job{ID: id, ProjectID: "proj-1"}, nil
	}}
}

func TestHandleJobHistory_Success(t *testing.T) {
	t.Parallel()
	as := &AnalyticsStoreMock{
		GetJobHistoryFunc: func(_ context.Context, _, jobID string, _, _ time.Time, bucket string) ([]store.JobHistoryBucket, error) {
			require.Equal(t, "job-1", jobID)
			require.Equal(t, "day", bucket)

			return []store.JobHistoryBucket{
				{Period: "2026-01-01T00:00:00Z", Completed: 5, Failed: 1, AvgDurationMs: 1000, P95DurationMs: 3000},
			}, nil
		},
	}
	srv := newTestServerWithAnalytics(t, ownJobStore(), as, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", analyticsURL("job-history", validFrom(), validTo(), "job_id", "job-1"), "", "proj-1"))
	require.Equal(t, 200, w.Code)
}

func TestHandleJobHistory_MissingParams(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", "/v2/analytics/job-history?job_id=job-1", "", "proj-1"))
	require.Equal(t, 400, w.Code)
}

func TestHandleJobHistory_StoreError(t *testing.T) {
	t.Parallel()
	as := &AnalyticsStoreMock{
		GetJobHistoryFunc: func(_ context.Context, _, _ string, _, _ time.Time, _ string) ([]store.JobHistoryBucket, error) {
			return nil, errors.New("db error")
		},
	}
	srv := newTestServerWithAnalytics(t, ownJobStore(), as, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", analyticsURL("job-history", validFrom(), validTo(), "job_id", "job-1"), "", "proj-1"))
	require.Equal(t, 500, w.Code)
}

func TestHandleJobComparison_Success(t *testing.T) {
	t.Parallel()
	as := &AnalyticsStoreMock{
		GetJobComparisonFunc: func(_ context.Context, _ string, jobIDs []string, _, _ time.Time) ([]store.JobComparison, error) {
			require.Len(t,
				jobIDs, 2)

			return []store.JobComparison{
				{JobID: "job-1", Slug: "my-job", Total: 100, SuccessRate: 0.95, AvgDurationMs: 1200, Cost: 50000},
			}, nil
		},
	}
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, as, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", analyticsURL("job-comparison", validFrom(), validTo(), "job_ids", "job-1,job-2"), "", "proj-1"))
	require.Equal(t, 200, w.Code)
}

func TestHandleJobComparison_MissingJobIDs(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", analyticsURL("job-comparison", validFrom(), validTo()), "", "proj-1"))
	require.Equal(t, 400, w.Code)
}

func TestHandleJobReliability_Success(t *testing.T) {
	t.Parallel()
	as := &AnalyticsStoreMock{
		GetJobReliabilityFunc: func(_ context.Context, _ string, _, _ time.Time, limit int) ([]store.JobReliability, error) {
			require.Equal(t, 10, limit)

			return []store.JobReliability{
				{JobID: "job-1", Slug: "flaky-job", Total: 100, SuccessRate: 0.5, Failed: 50},
			}, nil
		},
	}
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, as, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", analyticsURL("job-reliability", validFrom(), validTo()), "", "proj-1"))
	require.Equal(t, 200, w.Code)
}

func TestHandleRunsByVersion_Success(t *testing.T) {
	t.Parallel()
	as := &AnalyticsStoreMock{
		GetRunsByVersionFunc: func(_ context.Context, _, jobID string, _, _ time.Time) ([]store.RunsByVersion, error) {
			require.Equal(t, "job-1", jobID)

			return []store.RunsByVersion{
				{VersionID: "v1", Total: 50, Completed: 48, Failed: 2, AvgDurationMs: 1200},
			}, nil
		},
	}
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, as, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", analyticsURL("runs-by-version", validFrom(), validTo(), "job_id", "job-1"), "", "proj-1"))
	require.Equal(t, 200, w.Code)
}

func TestHandleRunsByVersion_MissingJobID(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", analyticsURL("runs-by-version", validFrom(), validTo()), "", "proj-1"))
	require.Equal(t, 400, w.Code)
}

func TestHandleTopFailingJobs_Success(t *testing.T) {
	t.Parallel()
	as := &AnalyticsStoreMock{
		GetTopFailingJobsFunc: func(_ context.Context, _ string, _, _ time.Time, _ int) ([]store.TopFailingJob, error) {
			return []store.TopFailingJob{
				{JobID: "job-1", Slug: "bad-job", FailedCount: 30, Total: 100, FailureRate: 0.3},
			}, nil
		},
	}
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, as, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", analyticsURL("top-failing-jobs", validFrom(), validTo()), "", "proj-1"))
	require.Equal(t, 200, w.Code)
}

func TestHandleTopFailingJobs_InvalidLimit(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", analyticsURL("top-failing-jobs", validFrom(), validTo(), "limit", "abc"), "", "proj-1"))
	require.Equal(t, 400, w.Code)
}
