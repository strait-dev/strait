package rest

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

func newJobEndpointTestServer(t *testing.T, job *domain.Job, capture *atomic.Pointer[capturedEndpointUpdate]) *Server {
	t.Helper()
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, _ string) (*domain.Job, error) {
			snapshot := *job
			return &snapshot, nil
		},
		ListJobSecretsFunc: func(_ context.Context, _ store.TenantScope, _ string, _ string, _ int, _ *domain.PageCursor) ([]domain.JobSecret, error) {
			return nil, nil
		},
		UpdateJobEndpointFunc: func(_ context.Context, _ store.TenantScope, jobID, endpointURL, fallbackURL, signingSecret string) error {
			capture.Store(&capturedEndpointUpdate{
				JobID:         jobID,
				EndpointURL:   endpointURL,
				FallbackURL:   fallbackURL,
				SigningSecret: signingSecret,
			})
			job.EndpointURL = endpointURL
			job.FallbackEndpointURL = fallbackURL
			job.EndpointSigningSecret = signingSecret
			return nil
		},
	}
	return newTestServerWithEncryptor(t, ms, &mockQueue{}, &mockEncryptor{})
}

type capturedEndpointUpdate struct {
	JobID         string
	EndpointURL   string
	FallbackURL   string
	SigningSecret string
}

func TestSetJobEndpoint_SSRFErrorIsSanitized(t *testing.T) {
	t.Parallel()

	job := &domain.Job{ID: "job-1", ProjectID: "proj-1", EndpointSigningSecret: "esec_preexisting"}
	var capture atomic.Pointer[capturedEndpointUpdate]
	srv := newJobEndpointTestServer(t, job, &capture)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")

	_, err := srv.handleSetJobEndpoint(ctx, &SetJobEndpointInput{
		JobID: "job-1",
		Body:  SetJobEndpointRequest{EndpointURL: new("http://127.0.0.1:8080/run")},
	})
	require.Error(t, err)

	msg := err.Error()
	require.Contains(
		t, msg, "endpoint_url failed validation")
	require.False(t, strings.Contains(msg,
		"127.0.0.1",
	) || strings.Contains(msg, "private") || strings.Contains(msg, "loopback"),
	)
	require.Nil(t, capture.
		Load())
}

func TestSetJobEndpoint_URLOnlyUpdatePreservesSecret(t *testing.T) {
	t.Parallel()

	job := &domain.Job{
		ID:                    "job-1",
		ProjectID:             "proj-1",
		EndpointURL:           "https://old.example.com/run",
		EndpointSigningSecret: "esec_preexisting_secret",
	}
	var capture atomic.Pointer[capturedEndpointUpdate]
	srv := newJobEndpointTestServer(t, job, &capture)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")

	out, err := srv.handleSetJobEndpoint(ctx, &SetJobEndpointInput{
		JobID: "job-1",
		Body:  SetJobEndpointRequest{EndpointURL: new("https://new.example.com/run")},
	})
	require.NoError(t, err)

	sent := capture.Load()
	require.NotNil(t, sent)
	require.NotEqual(t, "esec_preexisting_secret",

		sent.
			SigningSecret,
	)
	require.True(
		t, straitcrypto.
			IsEncryptedField(sent.
				SigningSecret,
			))
	require.Empty(t, out.
		Body.SigningSecret,
	)
}

func TestSetJobEndpoint_RotateOptInReturnsNewSecret(t *testing.T) {
	t.Parallel()

	job := &domain.Job{
		ID:                    "job-1",
		ProjectID:             "proj-1",
		EndpointURL:           "https://old.example.com/run",
		EndpointSigningSecret: "esec_preexisting_secret",
	}
	var capture atomic.Pointer[capturedEndpointUpdate]
	srv := newJobEndpointTestServer(t, job, &capture)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")

	out, err := srv.handleSetJobEndpoint(ctx, &SetJobEndpointInput{
		JobID: "job-1",
		Body: SetJobEndpointRequest{
			EndpointURL:         new("https://new.example.com/run"),
			RotateSigningSecret: true,
		},
	})
	require.NoError(t, err)

	sent := capture.Load()
	require.NotNil(t, sent)
	require.NotEqual(t, "esec_preexisting_secret",

		sent.
			SigningSecret,
	)
	require.True(
		t, straitcrypto.
			IsEncryptedField(sent.
				SigningSecret,
			))
	require.NotEmpty(t, out.Body.SigningSecret)
	require.True(
		t, strings.HasPrefix(out.Body.
			SigningSecret,

			"esec_",
		))
	require.NotEqual(t, sent.
		SigningSecret,
		out.Body.SigningSecret,
	)
}

func TestSetJobEndpoint_RotateFalseDoesNotReturnSecret(t *testing.T) {
	t.Parallel()

	job := &domain.Job{
		ID:                    "job-1",
		ProjectID:             "proj-1",
		EndpointSigningSecret: "esec_existing",
	}
	var capture atomic.Pointer[capturedEndpointUpdate]
	srv := newJobEndpointTestServer(t, job, &capture)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")

	out, err := srv.handleSetJobEndpoint(ctx, &SetJobEndpointInput{
		JobID: "job-1",
		Body: SetJobEndpointRequest{
			EndpointURL:         new("https://new.example.com/run"),
			RotateSigningSecret: false,
		},
	})
	require.NoError(t, err)
	require.Empty(t, out.
		Body.SigningSecret,
	)
}
