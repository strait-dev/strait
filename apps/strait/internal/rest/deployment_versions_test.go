package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestCreateDeploymentVersion_RUNS219(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		CreateDeploymentVersionFunc: func(_ context.Context, deployment *domain.DeploymentVersion) error {
			deployment.ID = "dep-1"
			deployment.CreatedAt = time.Now()
			deployment.UpdatedAt = deployment.CreatedAt
			return nil
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, nil)
	body := `{
		"project_id":"proj-1",
		"environment":"production",
		"runtime":"node",
		"artifact_uri":"https://example.com/artifacts/dep-1.tgz",
		"manifest":{"jobs":1},
		"checksum":"sha256:abc"
	}`

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/deployments", body))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)

	var response map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &response,
	))
	require.Equal(t, "dep-1", response["id"])
	require.Equal(t, string(domain.
		DeploymentVersionStatusDraft,
	), response["status"])
}

func TestCreateDeploymentVersion_WithCanaryStrategy_BUN063(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		CreateDeploymentVersionFunc: func(_ context.Context, deployment *domain.DeploymentVersion) error {
			deployment.ID = "dep-canary"
			deployment.CreatedAt = time.Now()
			deployment.UpdatedAt = deployment.CreatedAt
			if deployment.Strategy != domain.DeploymentStrategyCanary {
				return errors.New("expected canary strategy")
			}
			if deployment.CanaryPercent == nil || *deployment.CanaryPercent != 25 {
				return errors.New("expected canary_percent = 25")
			}
			if deployment.CanaryDuration == nil || *deployment.CanaryDuration != 10*time.Minute {
				return errors.New("expected a canary duration of 10m")
			}
			return nil
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, nil)
	body := `{
		"project_id":"proj-1",
		"environment":"production",
		"runtime":"node",
		"artifact_uri":"https://example.com/artifacts/dep-canary.tgz",
		"strategy":"canary",
		"canary_percent":25,
		"canary_duration_secs":600
	}`

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/deployments", body))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)

	var response map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &response,
	))
	require.Equal(t, "canary", response["strategy"])
}

func TestValidCanaryPercent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		percent *int
		want    bool
	}{
		{name: "nil", percent: nil, want: false},
		{name: "zero", percent: new(0), want: false},
		{name: "one", percent: new(1), want: true},
		{name: "fifty", percent: new(50), want: true},
		{name: "ninety nine", percent: new(99), want: true},
		{name: "hundred", percent: new(100), want: false},
		{name: "negative", percent: new(-1), want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, tt.want, validCanaryPercent(tt.percent))
		})
	}
}

func TestCreateDeploymentVersion_CanaryRequiresPercent_BUN064(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{
		"project_id":"proj-1",
		"environment":"production",
		"runtime":"node",
		"artifact_uri":"https://example.com/artifacts/dep-1.tgz",
		"strategy":"canary"
	}`

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/deployments", body))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestCreateDeploymentVersion_DirectDefault_BUN062(t *testing.T) {
	t.Parallel()

	var captured *domain.DeploymentVersion
	ms := &APIStoreMock{
		CreateDeploymentVersionFunc: func(_ context.Context, deployment *domain.DeploymentVersion) error {
			captured = deployment
			deployment.ID = "dep-direct"
			deployment.CreatedAt = time.Now()
			deployment.UpdatedAt = deployment.CreatedAt
			return nil
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, nil)
	body := `{
		"project_id":"proj-1",
		"environment":"production",
		"runtime":"node",
		"artifact_uri":"https://example.com/artifacts/dep-1.tgz"
	}`

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/deployments", body))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)
	require.Equal(t, domain.DeploymentStrategyDirect,

		captured.
			Strategy)

	var response map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &response,
	))
	require.Equal(t, "direct", response["strategy"])
}

func TestCreateDeploymentVersion_InvalidStrategy(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{
		"project_id":"proj-1",
		"environment":"production",
		"runtime":"node",
		"artifact_uri":"https://example.com/artifacts/dep-1.tgz",
		"strategy":"blue_green"
	}`

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/deployments", body))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestDeploymentEnvironment_EnvironmentBoundKeyCannotUseAnotherLabel(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEnvironmentFunc: func(_ context.Context, _ store.TenantScope, id string) (*domain.Environment, error) {
			if id != "env-staging" {
				return nil, store.ErrEnvironmentNotFound
			}
			return &domain.Environment{ID: id, ProjectID: "proj-1", Name: "Staging", Slug: "staging"}, nil
		},
		CreateDeploymentVersionFunc: func(_ context.Context, deployment *domain.DeploymentVersion) error {
			if deployment.Environment != "staging" {
				require.Fail(t, "a mismatched environment must not create a deployment")
				return nil
			}
			deployment.ID = "dep-staging"
			deployment.CreatedAt = time.Now()
			deployment.UpdatedAt = deployment.CreatedAt
			return nil
		},
		FinalizeDeploymentVersionFunc: func(context.Context, string, string, string) (*domain.DeploymentVersion, error) {
			require.Fail(t, "a mismatched environment must not finalize a deployment")
			return nil, store.ErrDeploymentVersionNotFound
		},
		PromoteDeploymentVersionFunc: func(context.Context, string, string, string, string) (*domain.DeploymentVersion, error) {
			require.Fail(t, "a mismatched environment must not promote a deployment")
			return nil, store.ErrDeploymentVersionNotFound
		},
		RollbackDeploymentVersionFunc: func(context.Context, string, string, string, string) (*domain.DeploymentVersion, error) {
			require.Fail(t, "a mismatched environment must not roll back a deployment")
			return nil, store.ErrDeploymentVersionNotFound
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-staging")

	cases := []struct {
		name string
		call func() error
	}{
		{
			name: "create",
			call: func() error {
				_, err := srv.handleCreateDeploymentVersion(ctx, &CreateDeploymentVersionInput{Body: createDeploymentVersionRequest{
					ProjectID: "proj-1", Environment: "production", Runtime: "node", ArtifactURI: "https://example.com/dep.tgz",
				}})
				return err
			},
		},
		{
			name: "finalize",
			call: func() error {
				_, err := srv.handleFinalizeDeploymentVersion(ctx, &FinalizeDeploymentVersionInput{
					DeploymentID: "dep-1", Body: finalizeDeploymentVersionRequest{ProjectID: "proj-1", Environment: "production"},
				})
				return err
			},
		},
		{
			name: "promote",
			call: func() error {
				_, err := srv.handlePromoteDeploymentVersion(ctx, &PromoteDeploymentVersionInput{
					DeploymentID: "dep-1", Body: deploymentVersionMutationRequest{ProjectID: "proj-1", Environment: "production"},
				})
				return err
			},
		},
		{
			name: "rollback",
			call: func() error {
				_, err := srv.handleRollbackDeploymentVersion(ctx, &RollbackDeploymentVersionInput{
					DeploymentID: "dep-1", Body: deploymentVersionMutationRequest{ProjectID: "proj-1", Environment: "production"},
				})
				return err
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := tc.call()
			require.True(t, isHumaStatusError(err, http.StatusNotFound), "got %v", err)
		})
	}

	_, err := srv.handleCreateDeploymentVersion(ctx, &CreateDeploymentVersionInput{Body: createDeploymentVersionRequest{
		ProjectID: "proj-1", Environment: "staging", Runtime: "node", ArtifactURI: "https://example.com/dep.tgz",
	}})
	require.NoError(t, err)
}

func TestFinalizeDeploymentVersion_NotFound(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		FinalizeDeploymentVersionFunc: func(_ context.Context, _, _, _ string) (*domain.DeploymentVersion, error) {
			return nil, store.ErrDeploymentVersionNotFound
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/deployments/dep-404/finalize", `{"project_id":"proj-1","environment":"production"}`))
	require.Equal(t, http.StatusNotFound,
		w.
			Code)
}

func TestPromoteDeploymentVersion(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		PromoteDeploymentVersionFunc: func(_ context.Context, deploymentID, projectID, environment, _ string) (*domain.DeploymentVersion, error) {
			if deploymentID != "dep-2" || projectID != "proj-1" || environment != "production" {
				return nil, errors.New("unexpected promote input")
			}
			now := time.Now()
			return &domain.DeploymentVersion{
				ID:          deploymentID,
				ProjectID:   projectID,
				Environment: environment,
				Status:      domain.DeploymentVersionStatusPromoted,
				PromotedAt:  &now,
			}, nil
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/deployments/dep-2/promote", `{"project_id":"proj-1","environment":"production"}`))
	require.Equal(t, http.StatusOK,
		w.Code)

	var response map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &response,
	))
	require.Equal(t, string(domain.
		DeploymentVersionStatusPromoted,
	), response["status"])
}
