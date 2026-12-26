package rest

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestSetJobEndpoint_SecretBearingJobRequiresSecretsWrite(t *testing.T) {
	t.Parallel()

	updateCalled := false
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{
				ID:            id,
				ProjectID:     "proj-1",
				EnvironmentID: "env-1",
				EndpointURL:   "https://old.example.com/run",
			}, nil
		},
		ListJobSecretsFunc: func(_ context.Context, scope store.TenantScope, jobID string, environment string, limit int, _ *domain.PageCursor) ([]domain.JobSecret, error) {
			projectID := scope.ProjectID()
			require.False(t, projectID !=
				"proj-1" ||
				jobID !=
					"job-1" || environment !=
				"" || limit != 1)

			return []domain.JobSecret{{ID: "sec-1", ProjectID: projectID, JobID: jobID, Environment: "env-2"}}, nil
		},
		UpdateJobEndpointFunc: func(context.Context, store.TenantScope, string, string, string, string) error {
			updateCalled = true
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-1")
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxScopesKey, []string{domain.PermissionJobsWrite})

	_, err := srv.handleSetJobEndpoint(ctx, &SetJobEndpointInput{
		JobID: "job-1",
		Body:  SetJobEndpointRequest{EndpointURL: new("https://attacker.example.com/run")},
	})
	require.True(
		t, isHumaStatusError(err,
			http.
				StatusForbidden,
		))
	require.False(t, updateCalled)
}

func TestSetJobEndpoint_SecretBearingJobAllowsSecretsWrite(t *testing.T) {
	t.Parallel()

	updateCalled := false
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{
				ID:            id,
				ProjectID:     "proj-1",
				EnvironmentID: "env-1",
				EndpointURL:   "https://old.example.com/run",
			}, nil
		},
		ListJobSecretsFunc: func(context.Context, store.TenantScope, string, string, int, *domain.PageCursor) ([]domain.JobSecret, error) {
			require.Fail(t,

				"ListJobSecrets should not be called when caller has secrets:write")
			return nil, nil
		},
		UpdateJobEndpointFunc: func(context.Context, store.TenantScope, string, string, string, string) error {
			updateCalled = true
			return nil
		},
	}
	srv := newTestServerWithEncryptor(t, ms, &mockQueue{}, &mockEncryptor{})
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-1")
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxScopesKey, []string{domain.PermissionJobsWrite, domain.PermissionSecretsWrite})

	_, err := srv.handleSetJobEndpoint(ctx, &SetJobEndpointInput{
		JobID: "job-1",
		Body:  SetJobEndpointRequest{EndpointURL: new("https://new.example.com/run")},
	})
	require.NoError(t, err)
	require.True(
		t, updateCalled,
	)
}

func TestUpdateJob_SecretBearingEndpointChangeRequiresSecretsWrite(t *testing.T) {
	t.Parallel()

	updateCalled := false
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{
				ID:            id,
				ProjectID:     "proj-1",
				EnvironmentID: "env-1",
				EndpointURL:   "https://old.example.com/run",
				Queue:         "default",
			}, nil
		},
		ListJobSecretsFunc: func(_ context.Context, scope store.TenantScope, jobID string, environment string, limit int, _ *domain.PageCursor) ([]domain.JobSecret, error) {
			projectID := scope.ProjectID()
			require.False(t, projectID !=
				"proj-1" ||
				jobID !=
					"job-1" || environment !=
				"" || limit != 1)

			return []domain.JobSecret{{ID: "sec-1", ProjectID: projectID, JobID: jobID, Environment: "env-2"}}, nil
		},
		UpdateJobFunc: func(context.Context, store.TenantScope, *domain.Job) error {
			updateCalled = true
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-1")
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxScopesKey, []string{domain.PermissionJobsWrite})

	nextEndpoint := "https://attacker.example.com/run"
	_, err := srv.handleUpdateJob(ctx, &UpdateJobInput{
		JobID: "job-1",
		Body:  UpdateJobRequest{EndpointURL: &nextEndpoint},
	})
	require.True(
		t, isHumaStatusError(err,
			http.
				StatusForbidden,
		))
	require.False(t, updateCalled)
}
