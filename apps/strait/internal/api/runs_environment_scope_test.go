//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package api

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func envScopedRunCtx() context.Context {
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-prod")
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	return context.WithValue(ctx, ctxActorIDKey, "apikey:test")
}

func newEnvScopedRunServer(t *testing.T) *Server {
	t.Helper()

	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, runID string) (*domain.JobRun, error) {
			return &domain.JobRun{
				ID:        runID,
				JobID:     "job-1",
				ProjectID: "proj-1",
				Status:    domain.RunStateRunning,
			}, nil
		},
		GetJobFunc: func(_ context.Context, _ string) (*domain.Job, error) {
			return &domain.Job{ID: "job-1", ProjectID: "proj-1", EnvironmentID: "env-staging", Enabled: true}, nil
		},
	}
	return newTestServer(t, ms, &mockQueue{}, nil)
}

func TestRunEnvironmentScope_MutatingHandlersRejectEnvironmentMismatch(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		call func(*Server, context.Context) error
	}{
		{
			name: "cancel",
			call: func(s *Server, ctx context.Context) error {
				_, err := s.handleCancelRun(ctx, &CancelRunInput{RunID: "run-1"})
				return err
			},
		},
		{
			name: "dependency_status",
			call: func(s *Server, ctx context.Context) error {
				_, err := s.handleGetRunDependencyStatus(ctx, &GetRunDependencyStatusInput{RunID: "run-1"})
				return err
			},
		},
		{
			name: "replay",
			call: func(s *Server, ctx context.Context) error {
				_, err := s.handleReplayRun(ctx, &ReplayRunInput{RunID: "run-1"})
				return err
			},
		},
		{
			name: "reschedule",
			call: func(s *Server, ctx context.Context) error {
				_, err := s.handleRescheduleRun(ctx, &RescheduleRunInput{
					RunID: "run-1",
					Body:  RescheduleRunRequest{ScheduledAt: time.Now().Add(time.Hour)},
				})
				return err
			},
		},
		{
			name: "pause",
			call: func(s *Server, ctx context.Context) error {
				_, err := s.handlePauseRun(ctx, &PauseRunInput{RunID: "run-1"})
				return err
			},
		},
		{
			name: "resume",
			call: func(s *Server, ctx context.Context) error {
				ms := mustBe[*APIStoreMock](t, s.store)
				ms.GetRunFunc = func(_ context.Context, runID string) (*domain.JobRun, error) {
					return &domain.JobRun{ID: runID, JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStatePaused}, nil
				}
				_, err := s.handleResumeRun(ctx, &ResumeRunInput{RunID: "run-1"})
				return err
			},
		},
		{
			name: "restart",
			call: func(s *Server, ctx context.Context) error {
				_, err := s.handleRestartRun(ctx, &RestartRunInput{RunID: "run-1"})
				return err
			},
		},
		{
			name: "bulk_replay_runs",
			call: func(s *Server, ctx context.Context) error {
				out, err := s.handleBulkReplayRuns(ctx, &BulkReplayRunsInput{Body: BulkReplayRunsRequest{RunIDs: []string{"run-1"}}})
				if err != nil {
					return err
				}
				raw, marshalErr := json.Marshal(out.Body["results"])
				require.NoError(t, marshalErr)

				var results []map[string]any
				require.NoError(t, json.Unmarshal(raw,
					&results,
				))
				require.False(t, len(results) !=
					1 || results[0]["status"] != "failed")

				return huma.Error404NotFound("run not found")
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := newEnvScopedRunServer(t)
			err := tc.call(srv, envScopedRunCtx())
			require.Error(t, err)
			require.True(
				t, isNotFound(err))
		})
	}
}

// envListStore records the scope and filter the list handler hands to the
// environment-aware store call, and lists what that store would: only the runs
// of the scope's environment.
type envListStore struct {
	*APIStoreMock

	environment string
	filter      store.RunListFilter
}

func (s *envListStore) ListRunsByProjectScoped(_ context.Context, scope store.TenantScope, filter store.RunListFilter) ([]domain.JobRun, error) {
	s.environment = tenantEnvironmentID(scope)
	s.filter = filter
	return []domain.JobRun{{ID: "run-prod", JobID: "job-prod", ProjectID: "proj-1", CreatedAt: time.Now().Add(-time.Minute)}}, nil
}

func TestHandleListRuns_EnvironmentScopeListsThroughTheEnvironmentScopedStoreCall(t *testing.T) {
	t.Parallel()

	ms := &envListStore{APIStoreMock: &APIStoreMock{}}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	out, err := srv.handleListRuns(envScopedRunCtx(), &ListRunsInput{Limit: "10", Status: "failed"})
	require.NoError(t, err)

	require.Len(t, out.Body.Data, 1)
	require.Equal(t, "run-prod", out.Body.Data[0].ID)
	require.Equal(t, "env-prod", ms.environment)
	require.NotNil(t, ms.filter.Status)
	require.Equal(t, domain.RunStateFailed, *ms.filter.Status)
	require.Equal(t, 11, ms.filter.Limit)
}

func TestHandleBulkReplayDeadLetterRuns_ProjectModeFiltersEnvironment(t *testing.T) {
	t.Parallel()

	var replayed []string
	ms := &APIStoreMock{
		ListDeadLetterRunsFunc: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.JobRun, error) {
			return []domain.JobRun{
				{ID: "run-prod", JobID: "job-prod", ProjectID: "proj-1", CreatedAt: time.Now().Add(-time.Minute)},
				{ID: "run-staging", JobID: "job-staging", ProjectID: "proj-1", CreatedAt: time.Now().Add(-2 * time.Minute)},
			}, nil
		},
		GetJobFunc: func(_ context.Context, jobID string) (*domain.Job, error) {
			switch jobID {
			case "job-prod":
				return &domain.Job{ID: jobID, ProjectID: "proj-1", EnvironmentID: "env-prod", Enabled: true}, nil
			case "job-staging":
				return &domain.Job{ID: jobID, ProjectID: "proj-1", EnvironmentID: "env-staging"}, nil
			default:
				return nil, nil
			}
		},
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{ID: id, JobID: "job-prod", ProjectID: "proj-1", Status: domain.RunStateDeadLetter}, nil
		},
	}

	srv := newTestServer(t, ms, &mockQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		replayed = append(replayed, run.ReplayOfRunID)
		return nil
	}}, nil)
	out, err := srv.handleBulkReplayDeadLetterRuns(envScopedRunCtx(), &BulkReplayDeadLetterRunsInput{
		Body: BulkReplayDeadLetterRunsRequest{ProjectID: "proj-1", Limit: 10},
	})
	require.NoError(t, err)
	require.NotNil(t, out)
	require.Equal(t, []string{"run-prod"}, replayed)
}

func TestHandleListDeadLetterRuns_EnvironmentScopeFiltersForeignRuns(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		ListDeadLetterRunsFunc: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.JobRun, error) {
			return []domain.JobRun{
				{ID: "run-prod", JobID: "job-prod", ProjectID: "proj-1", CreatedAt: time.Now().Add(-time.Minute)},
				{ID: "run-staging", JobID: "job-staging", ProjectID: "proj-1", CreatedAt: time.Now().Add(-2 * time.Minute)},
			}, nil
		},
		GetJobFunc: func(_ context.Context, jobID string) (*domain.Job, error) {
			switch jobID {
			case "job-prod":
				return &domain.Job{ID: jobID, ProjectID: "proj-1", EnvironmentID: "env-prod"}, nil
			case "job-staging":
				return &domain.Job{ID: jobID, ProjectID: "proj-1", EnvironmentID: "env-staging"}, nil
			default:
				return nil, nil
			}
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(envScopedRunCtx(), ctxScopesKey, []string{domain.ScopeRunsRead, domain.ScopeDLQReplay})
	out, err := srv.handleListDeadLetterRuns(ctx, &ListDeadLetterRunsInput{Limit: "10"})
	require.NoError(t, err)

	runs := out.Body.Data
	require.False(t, len(runs) !=
		1 || runs[0].ID !=
		"run-prod",
	)
}
