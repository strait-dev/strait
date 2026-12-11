package api

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestDeepSec_BulkTriggerRejectsCrossEnvironmentJob(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			job := testEnabledJob(id)
			job.EnvironmentID = "env-staging"
			return job, nil
		},
		CreateBatchOperationFunc: func(context.Context, *domain.BatchOperation) error {
			require.Fail(t,

				"cross-environment bulk trigger must not create a batch")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-prod")

	_, err := srv.handleBulkTriggerJob(ctx, &BulkTriggerJobInput{
		JobID: "job-1",
		Body:  BulkTriggerRequest{Items: []BulkTriggerItem{{}}},
	})
	require.True(
		t, isHumaStatusError(err,
			http.
				StatusNotFound,
		))
}

func TestDeepSec_BulkCancelAllEnvironmentScopedRequiresJobFilter(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		BulkCancelByFilterScopedFunc: func(context.Context, store.TenantScope, store.BulkCancelFilter, time.Time, string) ([]string, error) {
			require.Fail(t,

				"environment-scoped bulk cancel without job_id must not reach store")
			return nil, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-prod")

	_, err := srv.handleBulkCancelAll(ctx, &BulkCancelAllInput{Body: BulkCancelAllRequest{Status: domain.RunStateQueued}})
	require.True(
		t, isHumaStatusError(err,
			http.
				StatusForbidden,
		))
}

func TestDeepSec_BulkCancelAllRejectsCrossEnvironmentJobFilter(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, ProjectID: "proj-1", EnvironmentID: "env-staging"}, nil
		},
		BulkCancelByFilterScopedFunc: func(context.Context, store.TenantScope, store.BulkCancelFilter, time.Time, string) ([]string, error) {
			require.Fail(t,

				"cross-environment bulk cancel must not reach store")
			return nil, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-prod")

	_, err := srv.handleBulkCancelAll(ctx, &BulkCancelAllInput{Body: BulkCancelAllRequest{JobID: "job-1"}})
	require.True(
		t, isHumaStatusError(err,
			http.
				StatusNotFound,
		))
}

func TestDeepSec_CreateJobRejectsEnvironmentScopedMismatch(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		CreateJobFunc: func(context.Context, *domain.Job) error {
			require.Fail(t,

				"environment-scoped create must not persist a job in another environment")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-prod")

	_, err := srv.handleCreateJob(ctx, &CreateJobInput{Body: CreateJobRequest{
		ProjectID:     "proj-1",
		EnvironmentID: "env-staging",
		Name:          "cross env",
		Slug:          "cross-env",
		EndpointURL:   "https://example.com/run",
	}})
	require.True(
		t, isHumaStatusError(err,
			http.
				StatusForbidden,
		))
}

func TestDeepSec_UpdateJobRejectsEnvironmentScopedMove(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			job := testEnabledJob(id)
			job.EnvironmentID = "env-prod"
			return job, nil
		},
		UpdateJobFunc: func(context.Context, store.TenantScope, *domain.Job) error {
			require.Fail(t,

				"environment-scoped update must not move the job to another environment")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-prod")
	targetEnv := "env-staging"

	_, err := srv.handleUpdateJob(ctx, &UpdateJobInput{
		JobID: "job-1",
		Body:  UpdateJobRequest{EnvironmentID: &targetEnv},
	})
	require.True(
		t, isHumaStatusError(err,
			http.
				StatusForbidden,
		))
}

// An environment-bound key's job reads carry its environment to the store,
// which narrows the statement. TestScopedJobReadsHoldAnEnvironment proves the
// statements.
func TestDeepSec_ListJobsFiltersEnvironmentScopedResults(t *testing.T) {
	t.Parallel()

	var scopes []store.TenantScope
	ms := &APIStoreMock{
		ListJobsFunc: func(_ context.Context, scope store.TenantScope, _ int, _ *domain.PageCursor) ([]domain.Job, error) {
			scopes = append(scopes, scope)
			return nil, nil
		},
		ListJobsByTagFunc: func(_ context.Context, scope store.TenantScope, _, _ string, _ int, _ *domain.PageCursor) ([]domain.Job, error) {
			scopes = append(scopes, scope)
			return nil, nil
		},
		GetJobBySlugFunc: func(_ context.Context, scope store.TenantScope, _ string) (*domain.Job, error) {
			scopes = append(scopes, scope)
			return nil, store.ErrJobNotFound
		},
		ListBatchOperationsFunc: func(_ context.Context, scope store.TenantScope, _ int, _ *domain.PageCursor) ([]domain.BatchOperation, error) {
			scopes = append(scopes, scope)
			return nil, nil
		},
		GetBatchOperationFunc: func(_ context.Context, scope store.TenantScope, _ string) (*domain.BatchOperation, error) {
			scopes = append(scopes, scope)
			return nil, store.ErrBatchOperationNotFound
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-prod")

	for _, input := range []*ListJobsInput{{}, {TagKey: "team"}, {Slug: "nightly"}} {
		_, err := srv.handleListJobs(ctx, input)
		require.NoError(t, err)
	}
	_, err := srv.handleListBatchOperations(ctx, &ListBatchOperationsInput{})
	require.NoError(t, err)
	_, err = srv.handleGetBatchOperation(ctx, &GetBatchOperationInput{BatchID: "batch-1"})
	require.True(t, isHumaStatusError(err, http.StatusNotFound))

	want, err := store.NewScope("proj-1", "env-prod")
	require.NoError(t, err)
	require.Len(t, scopes, 5)
	for _, scope := range scopes {
		require.Equal(t, want, scope)
	}
}

func TestDeepSec_BatchCreateRejectsInvalidCron_TRIG054(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		CreateJobFunc: func(context.Context, *domain.Job) error {
			require.Fail(t,

				"batch create must not persist invalid cron definitions")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")

	_, err := srv.handleBatchCreateJobs(ctx, &BatchCreateJobsInput{Body: BatchCreateJobsRequest{
		Jobs: []CreateJobRequest{{
			ProjectID:   "proj-1",
			Name:        "bad cron",
			Slug:        "bad-cron",
			EndpointURL: "https://example.com/run",
			Cron:        "* * *",
		}},
	}})
	require.Error(t, err)
}

func TestDeepSec_CreateJobDependencyRejectsCrossEnvironment(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			switch id {
			case "job-prod":
				return &domain.Job{ID: id, ProjectID: "proj-1", EnvironmentID: "env-prod"}, nil
			case "job-staging":
				return &domain.Job{ID: id, ProjectID: "proj-1", EnvironmentID: "env-staging"}, nil
			default:
				return nil, store.ErrJobNotFound
			}
		},
		CreateJobDependencyFunc: func(context.Context, *domain.JobDependency) error {
			require.Fail(t,

				"cross-environment dependency must not be created")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-prod")

	_, err := srv.handleCreateJobDependency(ctx, &CreateJobDependencyInput{
		JobID: "job-prod",
		Body:  CreateJobDependencyRequest{DependsOnJobID: "job-staging"},
	})
	require.True(
		t, isHumaStatusError(err,
			http.
				StatusBadRequest,
		))
}

func TestDeepSec_UsageDateRangeRejectsMultiYearWindows(t *testing.T) {
	t.Parallel()

	_, _, err := parseDateRangeTyped("2024-01-01", "2026-01-01")
	require.Error(t, err)
}
