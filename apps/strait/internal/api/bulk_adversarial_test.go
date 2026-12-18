package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestBulkTrigger_RateLimitCountsPendingBatchItems_RUNS203(t *testing.T) {
	t.Parallel()

	var enqueued atomic.Bool
	job := testEnabledJob("job-rate")
	job.RateLimitMax = 2
	job.RateLimitWindowSecs = 60
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			require.Equal(t, job.ID, id)

			return job, nil
		},
		GetProjectQuotaFunc: func(_ context.Context, scope store.ProjectScope) (*store.ProjectQuota, error) {
			projectID := scope.ProjectID()
			return &store.ProjectQuota{ProjectID: projectID}, nil
		},
		CountRunsForJobSinceFunc: func(_ context.Context, jobID string, _ time.Duration) (int, error) {
			require.Equal(t, job.ID, jobID)

			return 1, nil
		},
	}
	mq := &mockQueue{enqueueBatchFn: func(_ context.Context, _ []*domain.JobRun) (int64, error) {
		enqueued.Store(true)
		return 0, nil
	}}
	srv := newTestServer(t, ms, mq, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-rate/trigger/bulk", `{"items":[{},{}]}`))
	require.Equal(t, http.StatusTooManyRequests,

		w.Code,
	)
	require.False(t, enqueued.Load())
}

func TestBulkTrigger_DailyCostBudgetExceeded(t *testing.T) {
	t.Parallel()

	var enqueued atomic.Bool
	var budgetChecks atomic.Int64
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return testEnabledJob(id), nil
		},
		GetProjectQuotaFunc: func(_ context.Context, scope store.ProjectScope) (*store.ProjectQuota, error) {
			projectID := scope.ProjectID()
			return &store.ProjectQuota{ProjectID: projectID, MaxDailyCostMicrousd: 5000, Timezone: "UTC"}, nil
		},
		SumProjectDailyCostMicrousdFunc: func(_ context.Context, projectID string, timezone string) (int64, error) {
			budgetChecks.Add(1)
			require.Equal(t, "proj-1", projectID)
			require.Equal(t, "UTC", timezone)

			return 5000, nil
		},
	}
	mq := &mockQueue{enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
		enqueued.Store(true)
		return nil
	}}
	srv := newTestServer(t, ms, mq, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-budget/trigger/bulk", `{"items":[{},{}]}`))
	require.Equal(t, http.StatusTooManyRequests,

		w.Code,
	)
	require.False(t, enqueued.Load())
	require.EqualValues(t, 1, budgetChecks.
		Load())
}

func TestBulkTrigger_DailyCostBudgetAllIdempotencyHitsBypass(t *testing.T) {
	t.Parallel()

	existingRun := &domain.JobRun{ID: "existing-run", Status: domain.RunStateCompleted}
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return testEnabledJob(id), nil
		},
		GetProjectQuotaFunc: func(_ context.Context, scope store.ProjectScope) (*store.ProjectQuota, error) {
			projectID := scope.ProjectID()
			return &store.ProjectQuota{ProjectID: projectID, MaxDailyCostMicrousd: 5000, Timezone: "UTC"}, nil
		},
		GetRunByIdempotencyKeyFunc: func(_ context.Context, _ string, _ string) (*domain.JobRun, error) {
			return existingRun, nil
		},
		SumProjectDailyCostMicrousdFunc: func(_ context.Context, _ string, _ string) (int64, error) {
			require.Fail(t,

				"daily budget must not be checked when every item is an idempotency hit")
			return 0, nil
		},
	}
	mq := &mockQueue{enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
		require.Fail(t,

			"idempotency-only bulk trigger must not enqueue a new run")
		return nil
	}}
	srv := newTestServer(t, ms, mq, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(
		http.MethodPost,
		"/v1/jobs/job-budget/trigger/bulk",
		`{"items":[{"idempotency_key":"cached-a"},{"idempotency_key":"cached-b"}]}`,
	))
	require.Equal(t, http.StatusCreated,

		w.Code)

	var resp BulkTriggerResponse
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(),
		&resp))
	require.Equal(t, 0, resp.Created)

	for _, result := range resp.Results {
		require.True(
			t, result.IdempotencyHit,
		)
	}
}

func TestBulkTrigger_DailyCostBudgetCheckedOnceForNewBatch_RUNS243(t *testing.T) {
	t.Parallel()

	var budgetChecks atomic.Int64
	var enqueued atomic.Int64
	ms := &APIStoreMock{
		AreJobDependenciesSatisfiedFunc: dependenciesMet,
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return testEnabledJob(id), nil
		},
		GetProjectQuotaFunc: func(_ context.Context, scope store.ProjectScope) (*store.ProjectQuota, error) {
			projectID := scope.ProjectID()
			return &store.ProjectQuota{ProjectID: projectID, MaxDailyCostMicrousd: 5000, Timezone: "UTC"}, nil
		},
		SumProjectDailyCostMicrousdFunc: func(_ context.Context, _ string, _ string) (int64, error) {
			budgetChecks.Add(1)
			return 3000, nil
		},
	}
	mq := &mockQueue{enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
		enqueued.Add(1)
		return nil
	}}
	srv := newTestServer(t, ms, mq, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-budget/trigger/bulk", `{"items":[{},{},{}]}`))
	require.Equal(t, http.StatusCreated,

		w.Code)
	require.EqualValues(t, 1, budgetChecks.
		Load())
	require.EqualValues(t, 3, enqueued.Load())
}
