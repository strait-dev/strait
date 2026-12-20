//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// TestTenantIso_Jobs_GetJobHealth_RejectsCrossProject verifies that a caller
// authenticated for project A cannot read job-health stats on a job that
// belongs to project B. The handler must return 404 (not 403) to avoid
// leaking existence.
func TestTenantIso_Jobs_GetJobHealth_RejectsCrossProject(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, ProjectID: "proj-bbb"}, nil
		},
		GetJobHealthStatsFunc: func(_ context.Context, _ string, _ time.Time) (*store.JobHealthStats, error) {
			require.Fail(t,

				"GetJobHealthStats must not be called for cross-project access")
			return nil, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
	_, err := srv.handleGetJobHealth(ctx, &GetJobHealthInput{JobID: "job-foreign", Window: "1h"})
	require.True(
		t, isHumaStatusError(err,
			http.StatusNotFound,
		))
}

// TestTenantIso_Jobs_GetJobHealth_RejectsCrossEnv verifies that an
// environment-scoped caller in env-prod cannot read health stats for a job
// that lives in env-staging within the same project.
func TestTenantIso_Jobs_GetJobHealth_RejectsCrossEnv(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, ProjectID: "proj-aaa", EnvironmentID: "env-staging"}, nil
		},
		GetJobHealthStatsFunc: func(_ context.Context, _ string, _ time.Time) (*store.JobHealthStats, error) {
			require.Fail(t,

				"GetJobHealthStats must not be called for cross-env access")
			return nil, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-prod")
	_, err := srv.handleGetJobHealth(ctx, &GetJobHealthInput{JobID: "job-1", Window: "1h"})
	require.True(
		t, isHumaStatusError(err,
			http.StatusNotFound,
		))
}

// A bulk switch writes the jobs of the caller's project only. The id of a job of another project reads as not found,
// as an id that does not exist does, and it does not reach the store.
func TestTenantIso_Jobs_BulkSwitch_LeavesForeignIDsAlone(t *testing.T) {
	t.Parallel()
	for _, enabled := range []bool{true, false} {
		for _, requested := range [][]string{{"foreign-1", "foreign-2"}, {"own-1", "foreign-1"}} {
			t.Run(fmt.Sprintf("enabled %t of %v", enabled, requested), func(t *testing.T) {
				t.Parallel()
				var written []string
				srv := newTestServer(t, &APIStoreMock{
					GetJobFunc: jobOf("proj-aaa"),
					BatchUpdateJobsEnabledFunc: func(_ context.Context, scope store.TenantScope, ids []string, to bool) (int64, error) {
						assert.Equal(t, "proj-aaa", scope.ProjectID())
						assert.Equal(t, enabled, to)
						written = append(written, ids...)
						return int64(len(ids)), nil
					},
				}, &mockQueue{}, nil)

				ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
				body := BatchJobIDsRequest{IDs: requested}
				var out *BatchUpdateResultOutput
				var err error
				if enabled {
					out, err = srv.handleBatchEnableJobs(ctx, &BatchEnableJobsInput{Body: body})
				} else {
					out, err = srv.handleBatchDisableJobs(ctx, &BatchDisableJobsInput{Body: body})
				}
				require.NoError(t, err)
				require.Len(t, out.Body.Results, len(requested))
				for i, result := range out.Body.Results {
					assert.Equal(t, requested[i], result.ID)
					if strings.HasPrefix(result.ID, "own") {
						assert.Nil(t, result.Error)
						assert.Contains(t, written, result.ID)
						continue
					}
					require.NotNil(t, result.Error)
					assert.Equal(t, ErrorCodeNotFound, result.Error.Code)
					assert.NotContains(t, written, result.ID)
				}
			})
		}
	}
}

// TestTenantIso_Jobs_BatchEnable_EmptyProjectCtx_Rejected ensures that a
// caller without a project context (e.g. an internal-secret caller missing
// X-Project-Id) is rejected with 400 instead of being able to update
// records across the entire fleet.
func TestTenantIso_Jobs_BatchEnable_EmptyProjectCtx_Rejected(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		BatchUpdateJobsEnabledFunc: func(_ context.Context, _ store.TenantScope, _ []string, _ bool) (int64, error) {
			require.Fail(t,

				"BatchUpdateJobsEnabled must not be called without project context")
			return 0, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	_, err := srv.handleBatchEnableJobs(context.Background(), &BatchEnableJobsInput{Body: BatchJobIDsRequest{IDs: []string{"job-1"}}})
	require.True(
		t, isHumaStatusError(err,
			http.StatusBadRequest,
		))
}

// TestTenantIso_Jobs_BatchDisable_EmptyProjectCtx_Rejected symmetric to enable.
func TestTenantIso_Jobs_BatchDisable_EmptyProjectCtx_Rejected(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		BatchUpdateJobsEnabledFunc: func(_ context.Context, _ store.TenantScope, _ []string, _ bool) (int64, error) {
			require.Fail(t,

				"BatchUpdateJobsEnabled must not be called without project context")
			return 0, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	_, err := srv.handleBatchDisableJobs(context.Background(), &BatchDisableJobsInput{Body: BatchJobIDsRequest{IDs: []string{"job-1"}}})
	require.True(
		t, isHumaStatusError(err,
			http.StatusBadRequest,
		))
}

// TestTenantIso_Jobs_BatchCreate_RejectsForeignProjectID checks that a
// per-item project-mismatch in the batch payload causes that item to fail
// with a "project not found" error rather than creating a job under a
// foreign project.
func TestTenantIso_Jobs_BatchCreate_RejectsForeignProjectID(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		CreateJobFunc: func(_ context.Context, _ *domain.Job) error {
			require.Fail(t,

				"CreateJob must not be called for foreign project ID")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
	out, err := srv.handleBatchCreateJobs(ctx, &BatchCreateJobsInput{Body: BatchCreateJobsRequest{
		Jobs: []CreateJobRequest{
			{
				ProjectID:   "proj-bbb",
				Name:        "Foreign Job",
				Slug:        "foreign-job",
				EndpointURL: "https://example.com/run",
			},
		},
	}})
	require.NoError(t, err)
	require.Len(t, out.Body.Results, 1)
	require.Nil(t, out.Body.Results[0].Job)
	require.NotNil(t, out.Body.Results[0].Error)
	require.Equal(t, "project_id does not match authenticated project", out.Body.Results[0].Error.Message)
}
