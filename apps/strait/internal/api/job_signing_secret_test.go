package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
)

func requireGeneratedSigningSecret(t *testing.T, enc Encryptor, sealed string) {
	t.Helper()
	require.True(t, straitcrypto.IsEncryptedField(sealed), "the secret is stored sealed")
	plaintext, err := straitcrypto.DecryptField(enc, sealed)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(plaintext, "esec_"))
	assert.Len(t, plaintext, len("esec_")+64)
}

// Dispatch refuses a call it cannot sign, so every path that makes or points a
// job gives it a signing secret.
func TestJobsGetAnEndpointSigningSecret(t *testing.T) {
	t.Parallel()
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	createRequest := CreateJobRequest{
		ProjectID:     "proj-1",
		Name:          "Job",
		Slug:          "job",
		EndpointURL:   "https://example.com/hook",
		ExecutionMode: string(domain.ExecutionModeHTTP),
	}
	capturingStore := func(captured *[]string) *APIStoreMock {
		return &APIStoreMock{
			CreateJobFunc: func(_ context.Context, job *domain.Job) error {
				*captured = append(*captured, job.EndpointSigningSecret)
				job.ID = "job-new"
				return nil
			},
			GetJobFunc: func(context.Context, string) (*domain.Job, error) {
				return &domain.Job{
					ID:            "job-source",
					ProjectID:     "proj-1",
					EndpointURL:   "https://example.com/hook",
					ExecutionMode: domain.ExecutionModeHTTP,
				}, nil
			},
		}
	}

	t.Run("DISP-066 a job created without a secret gets its own", func(t *testing.T) {
		t.Parallel()
		var captured []string
		enc := &mockEncryptor{}
		srv := newTestServerWithEncryptor(t, capturingStore(&captured), &mockQueue{}, enc) //nolint:contextcheck // building a server takes no context.

		for range 2 {
			_, err := srv.handleCreateJob(ctx, &CreateJobInput{Body: createRequest})
			require.NoError(t, err)
		}

		require.Len(t, captured, 2)
		requireGeneratedSigningSecret(t, enc, captured[0])
		assert.NotEqual(t, captured[0], captured[1])
	})

	t.Run("DISP-066 a clone of a job without a secret gets one", func(t *testing.T) {
		t.Parallel()
		var captured []string
		enc := &mockEncryptor{}
		srv := newTestServerWithEncryptor(t, capturingStore(&captured), &mockQueue{}, enc) //nolint:contextcheck // building a server takes no context.

		_, err := srv.handleCloneJob(ctx, &CloneJobInput{
			JobID: "job-source",
			Body:  CloneJobRequest{Name: "Clone", Slug: "clone"},
		})
		require.NoError(t, err)

		require.Len(t, captured, 1)
		requireGeneratedSigningSecret(t, enc, captured[0])
	})

	t.Run("DISP-066 setting the endpoint of a job without a secret stores one and does not return it", func(t *testing.T) {
		t.Parallel()
		job := &domain.Job{ID: "job-1", ProjectID: "proj-1", EndpointURL: "https://old.example.com/run"}
		var capture atomic.Pointer[capturedEndpointUpdate]
		srv := newJobEndpointTestServer(t, job, &capture) //nolint:contextcheck // building a server takes no context.

		out, err := srv.handleSetJobEndpoint(ctx, &SetJobEndpointInput{
			JobID: "job-1",
			Body:  SetJobEndpointRequest{EndpointURL: "https://new.example.com/run"},
		})
		require.NoError(t, err)

		stored := capture.Load()
		require.NotNil(t, stored)
		requireGeneratedSigningSecret(t, &mockEncryptor{}, stored.SigningSecret)
		assert.Empty(t, out.Body.SigningSecret)
	})

	t.Run("DISP-066 without an encryption key no secret is stored", func(t *testing.T) {
		t.Parallel()
		var captured []string
		srv := newTestServer(t, capturingStore(&captured), &mockQueue{}, nil) //nolint:contextcheck // building a server takes no context.

		_, err := srv.handleCreateJob(ctx, &CreateJobInput{Body: createRequest})
		require.NoError(t, err)

		assert.Equal(t, []string{""}, captured)
	})

	t.Run("DISP-066 an update cannot clear the secret", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		update := TypedHandler(srv, http.StatusOK, srv.handleUpdateJob)

		for _, body := range []string{`{"endpoint_signing_secret":""}`, `{"webhook_secret":""}`} {
			rec := httptest.NewRecorder()
			update(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPatch, "/v1/jobs/job-1", strings.NewReader(body)))
			assert.Equal(t, http.StatusUnprocessableEntity, rec.Code, body)
			assert.Contains(t, rec.Body.String(), "secret", body)
		}
	})
}
