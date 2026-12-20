package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
)

func newTestServerWithEncryption(t *testing.T, s APIStore, q *mockQueue) *Server {
	t.Helper()
	cfg := &config.Config{
		InternalSecret:      "test-secret-value",
		MaxBulkTriggerItems: 500,
		JWTSigningKey:       testJWTSigningKey,
		SecretEncryptionKey: "test-encryption-key-32-chars-ok",
	}
	var p pubsub.Publisher
	srv := NewServer(ServerDeps{
		Config: cfg,
		Store:  s,
		Queue:  q,
		PubSub: p,
	})
	closeOnCleanup(t, srv)
	return srv
}

func TestHandleCreateSecret_Success_PROJ046(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		CreateJobSecretFunc: func(_ context.Context, _ store.TenantScope, secret *domain.JobSecret) error {
			secret.ID = "sec-123"
			secret.KeyVersion = "v1"
			secret.CreatedAt = time.Now().UTC()
			secret.UpdatedAt = secret.CreatedAt
			return nil
		},
	}

	srv := newTestServerWithEncryption(t, ms, &mockQueue{})

	body := `{"project_id":"proj-1","job_id":"job-1","environment":"production","secret_key":"API_KEY","value":"super-secret"}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/secrets/", body))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.Equal(t, "sec-123", resp["id"])

	if _, ok := resp["encrypted_value"]; ok {
		require.Fail(t,

			"response should not include encrypted_value")
	}
	if _, ok := resp["value"]; ok {
		require.Fail(t,

			"response should not include value")
	}
}

type countingSecretEncryptor struct {
	calls int
}

func (e *countingSecretEncryptor) Encrypt(plaintext []byte) ([]byte, error) {
	e.calls++
	return append([]byte("api-encrypted:"), plaintext...), nil
}

func (e *countingSecretEncryptor) Decrypt(ciphertext []byte) ([]byte, error) {
	return ciphertext, nil
}

func TestHandleCreateSecret_LeavesEncryptionToStore(t *testing.T) {
	t.Parallel()

	apiEncryptor := &countingSecretEncryptor{}
	var storedValue string
	ms := &APIStoreMock{
		CreateJobSecretFunc: func(_ context.Context, _ store.TenantScope, secret *domain.JobSecret) error {
			storedValue = string(secret.Value.Reveal())
			secret.ID = "sec-plain"
			secret.KeyVersion = "v1"
			secret.CreatedAt = time.Now().UTC()
			secret.UpdatedAt = secret.CreatedAt
			return nil
		},
	}
	cfg := &config.Config{
		InternalSecret:      "test-secret-value",
		MaxBulkTriggerItems: 500,
		JWTSigningKey:       testJWTSigningKey,
		SecretEncryptionKey: "test-encryption-key-32-chars-ok",
	}
	srv := NewServer(ServerDeps{
		Config:    cfg,
		Store:     ms,
		Queue:     &mockQueue{},
		Encryptor: apiEncryptor,
	})
	closeOnCleanup(t, srv)

	body := `{"project_id":"proj-1","job_id":"job-1","environment":"production","secret_key":"API_KEY","value":"super-secret"}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/secrets/", body))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)
	require.Equal(t, "super-secret",
		storedValue,
	)
	require.Equal(t, 0, apiEncryptor.
		calls)
}

func TestHandleCreateSecret_MissingFields(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/secrets/", `{"project_id":"proj-1"}`))
	require.Equal(t, http.StatusUnprocessableEntity,

		w.Code)
}

func TestHandleListSecrets_Success_PROJ048(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		ListJobSecretsFunc: func(_ context.Context, scope store.TenantScope, jobID string, environment string, _ int, _ *domain.PageCursor) ([]domain.JobSecret, error) {
			projectID := scope.ProjectID()
			require.False(t, projectID !=
				"proj-1" ||
				jobID != "job-1" || environment !=
				"production",
			)

			return []domain.JobSecret{{ID: "sec-1", ProjectID: projectID, JobID: jobID, Environment: environment, SecretKey: "API_KEY", KeyVersion: "v1"}}, nil
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/secrets/?job_id=job-1&environment=production", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestHandleDeleteSecret_Success_PROJ049(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetJobSecretFunc: func(_ context.Context, _ store.TenantScope, id string) (*domain.JobSecret, error) {
			return &domain.JobSecret{ID: id, ProjectID: "test-project", SecretKey: "KEY"}, nil
		},
		DeleteJobSecretFunc: func(_ context.Context, scope store.TenantScope, id string) error {
			require.Equal(t, "test-project", scope.ProjectID())
			require.Equal(t, "sec-1", id)

			return nil
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodDelete, "/v2/secrets/sec-1", "", "test-project"))
	require.Equal(t, http.StatusNoContent,
		w.Code,
	)
}

func TestHandleCreateSecret_SealingUnavailable_Returns503(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		CreateJobSecretFunc: func(context.Context, store.TenantScope, *domain.JobSecret) error {
			return store.ErrSealerNotConfigured
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{"project_id":"proj-1","job_id":"job-1","secret_key":"API_KEY","value":"super-secret"}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/secrets/", body))
	require.Equal(t, http.StatusServiceUnavailable,

		w.Code)
}
