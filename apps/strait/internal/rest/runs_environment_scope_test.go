package rest

import (
	"context"
	"testing"
	"time"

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
			name: "dependency_status",
			call: func(s *Server, ctx context.Context) error {
				_, err := s.handleGetRunDependencyStatus(ctx, &GetRunDependencyStatusInput{RunID: "run-1"})
				return err
			},
		},
		{
			name: "replay",
			call: func(s *Server, ctx context.Context) error {
				_, err := s.handleReplayRun(context.WithValue(ctx, ctxScopesKey, []string{domain.PermissionRunsWrite}), &ReplayRunInput{RunID: "run-1", Body: ReplayRunRequest{From: "start"}})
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
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := newEnvScopedRunServer(t)
			srv.runControls = &fakeRunControls{}
			err := tc.call(srv, envScopedRunCtx())
			require.Error(t, err)
			require.True(
				t, isNotFound(err))
		})
	}
}

func TestHandleListRuns_EnvironmentScopeListsThroughTheEnvironmentScopedStoreCall(t *testing.T) {
	t.Parallel()

	var environment string
	var filter store.RunFilter
	ms := &APIStoreMock{}
	ms.SetListRunsFunc(func(_ context.Context, scope store.TenantScope, asked store.RunFilter) ([]domain.Run, error) {
		environment, filter = tenantEnvironmentID(scope), asked
		return []domain.Run{{ID: "run-prod", Kind: domain.RunKindJob, ProjectID: "proj-1", CreatedAt: time.Now().Add(-time.Minute)}}, nil
	})
	out, err := newTestServer(t, ms, &mockQueue{}, nil).handleListRuns(envScopedRunCtx(), &ListRunsInput{Limit: "10", Status: "failed"})
	require.NoError(t, err)

	require.Len(t, out.Body.Data, 1)
	require.Equal(t, "run-prod", out.Body.Data[0].ID)
	require.Equal(t, "env-prod", environment)
	require.Equal(t, []domain.RunStateName{domain.RunStateFailed}, filter.Statuses)
	require.Equal(t, 11, filter.Limit)
}
