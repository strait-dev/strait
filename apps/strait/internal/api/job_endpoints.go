package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/danielgtaylor/huma/v2"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

// SetJobEndpointRequest is the request body for setting a job's HTTP endpoint.
type SetJobEndpointRequest struct {
	EndpointURL         string `json:"endpoint_url" validate:"required,url"`
	FallbackEndpointURL string `json:"fallback_endpoint_url,omitempty" validate:"omitempty,url"`
	// RotateSigningSecret, when true, generates a fresh HMAC signing secret for
	// the job and returns it once in the response. When false (default), the
	// existing signing secret is preserved. URL-only updates do not rotate.
	RotateSigningSecret bool `json:"rotate_signing_secret,omitempty"`
}

// SetJobEndpointInput is the typed input for the set-endpoint route.
type SetJobEndpointInput struct {
	JobID string `path:"jobID"`
	Body  SetJobEndpointRequest
}

// SetJobEndpointResponse is the response body for the set-endpoint route.
type SetJobEndpointResponse struct {
	Job *domain.Job `json:"job"`
	// SigningSecret is populated only when RotateSigningSecret was true on the
	// request. Stored encrypted server-side; returned once and never again.
	SigningSecret string `json:"signing_secret,omitempty"`
}

// SetJobEndpointOutput is the typed output for the set-endpoint route.
type SetJobEndpointOutput struct {
	Body *SetJobEndpointResponse
}

func (s *Server) encryptEndpointSigningSecret(secret string) (string, error) {
	if secret == "" {
		return secret, nil
	}
	if s.encryptor == nil {
		return "", errors.New("endpoint signing secret encryption is not configured")
	}
	return straitcrypto.EncryptField(s.encryptor, secret)
}

func (s *Server) preserveOrEncryptEndpointSigningSecret(secret string) (string, error) {
	if secret == "" || straitcrypto.IsEncryptedField(secret) {
		return secret, nil
	}
	return straitcrypto.PreserveOrEncryptField(s.encryptor, secret)
}

func (s *Server) decryptEndpointSigningSecret(secret string) (string, error) {
	return straitcrypto.DecryptField(s.encryptor, secret)
}

// VerifyJobEndpointInput is the typed input for the verify-endpoint route.
type VerifyJobEndpointInput struct {
	JobID string `path:"jobID"`
}

// VerifyJobEndpointResult is the body returned by the verify-endpoint route.
type VerifyJobEndpointResult struct {
	Success    bool   `json:"success"`
	StatusCode int    `json:"status_code,omitempty"`
	LatencyMs  int64  `json:"latency_ms"`
	Error      string `json:"error,omitempty"`
}

// VerifyJobEndpointOutput is the typed output for the verify-endpoint route.
type VerifyJobEndpointOutput struct {
	Body VerifyJobEndpointResult
}

// handleSetJobEndpoint sets (or replaces) the HTTP endpoint URL for a job,
// validates against SSRF, and generates a fresh HMAC signing secret.
//
//nolint:gocognit,gocyclo,maintidx,cyclop // The SSRF guard and the endpoint write stay in one place.
func (s *Server) handleSetJobEndpoint(ctx context.Context, input *SetJobEndpointInput) (*SetJobEndpointOutput, error) {
	if err := s.validateEndpointURL(ctx, input.Body.EndpointURL); err != nil {
		slog.Warn("endpoint_url failed SSRF validation",
			"url", httputil.RedactURLForLog(input.Body.EndpointURL),
			"err", err.Error(),
			"actor", actorFromContext(ctx),
			fieldProjectID, projectIDFromContext(ctx),
		)
		return nil, huma.Error400BadRequest("endpoint_url failed validation")
	}
	if input.Body.FallbackEndpointURL != "" {
		if err := s.validateEndpointURL(ctx, input.Body.FallbackEndpointURL); err != nil {
			slog.Warn("fallback_endpoint_url failed SSRF validation",
				"url", httputil.RedactURLForLog(input.Body.FallbackEndpointURL),
				"err", err.Error(),
				"actor", actorFromContext(ctx),
				fieldProjectID, projectIDFromContext(ctx),
			)
			return nil, huma.Error400BadRequest("fallback_endpoint_url failed validation")
		}
	}

	job, err := s.tenantJob(ctx, input.JobID)
	if err != nil {
		if errors.Is(err, store.ErrJobNotFound) {
			return nil, huma.Error404NotFound("job not found")
		}
		return nil, internalError("failed to get job", err)
	}
	if err := requireProjectMatch(ctx, job.ProjectID); err != nil {
		return nil, huma.Error404NotFound("job not found")
	}
	if err := requireEnvironmentMatch(ctx, job.EnvironmentID); err != nil {
		return nil, huma.Error404NotFound("job not found")
	}
	s.emitInternalSecretBypassAuditIfProjectless(ctx, job.ProjectID, "set_job_endpoint.project_match", "handleSetJobEndpoint", fieldJob, job.ID)
	if err := s.requireSecretsWriteForSecretBearingEndpointChange(ctx, job, input.Body.EndpointURL, input.Body.FallbackEndpointURL); err != nil {
		return nil, err
	}

	// An existing signing secret is kept unless the caller asks for a new one
	// with rotate_signing_secret=true, which is the only case that returns it. A
	// job that has none gets one.
	signingSecret := job.EndpointSigningSecret
	var plaintextSecret string
	if input.Body.RotateSigningSecret {
		signingSecret, err = newEndpointSigningSecret()
		plaintextSecret = signingSecret
	} else {
		signingSecret, err = s.ensureEndpointSigningSecret(signingSecret)
	}
	if err != nil {
		return nil, internalError("failed to generate signing secret", err)
	}
	signingSecret, err = s.preserveOrEncryptEndpointSigningSecret(signingSecret)
	if err != nil {
		return nil, internalError("failed to encrypt endpoint signing secret", err)
	}

	scope, err := requestScopeIn(ctx, job.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.store.UpdateJobEndpoint(ctx, scope, input.JobID, input.Body.EndpointURL, input.Body.FallbackEndpointURL, signingSecret); err != nil {
		if errors.Is(err, store.ErrJobNotFound) {
			return nil, huma.Error404NotFound("job not found")
		}
		return nil, internalError("failed to update job endpoint", err)
	}

	slog.Info("job endpoint set",
		fieldJobID, input.JobID,
		"endpoint_url_host", urlHost(input.Body.EndpointURL),
		"rotated_signing_secret", input.Body.RotateSigningSecret,
		"actor", actorFromContext(ctx),
		fieldProjectID, projectIDFromContext(ctx),
	)
	s.emitAuditEvent(ctx, domain.AuditActionEndpointSet, fieldJob, input.JobID, map[string]any{
		fieldJobID:               input.JobID,
		"endpoint_url_host":      urlHost(input.Body.EndpointURL),
		"rotated_signing_secret": input.Body.RotateSigningSecret,
	})

	updated, err := s.tenantJob(ctx, input.JobID)
	if err != nil {
		return nil, internalError("failed to get updated job", err)
	}

	return &SetJobEndpointOutput{Body: &SetJobEndpointResponse{
		Job:           updated,
		SigningSecret: plaintextSecret,
	}}, nil
}

func (s *Server) requireSecretsWriteForSecretBearingEndpointChange(ctx context.Context, job *domain.Job, endpointURL, fallbackURL string) error {
	if job == nil {
		return nil
	}
	if job.EndpointURL == endpointURL && job.FallbackEndpointURL == fallbackURL {
		return nil
	}
	if s.hasProjectPermission(ctx, domain.ScopeSecretsWrite) {
		return nil
	}
	scope, err := requestProjectScope(job.ProjectID)
	if err != nil {
		return err
	}
	secrets, err := s.store.ListJobSecrets(ctx, scope, job.ID, job.EnvironmentID, 1, nil)
	if err != nil {
		return internalError("failed to check job secrets", fmt.Errorf("job %s: %w", job.ID, err))
	}
	if len(secrets) > 0 {
		return huma.Error403Forbidden("changing endpoint for a job with attached secrets requires secrets:write")
	}
	return nil
}

// What a test call to a caller's URL follows and reads.
const (
	maxTestCallRedirects = 3
	maxTestResponseBytes = 4096
)

// handleVerifyJobEndpoint sends a signed HMAC test ping to the job's stored
// endpoint URL and returns the outcome. Mirrors handleTestWebhook.
//
//nolint:gocognit,gocyclo,maintidx,cyclop // The SSRF guard and the outbound call stay in one place.
func (s *Server) handleVerifyJobEndpoint(ctx context.Context, input *VerifyJobEndpointInput) (*VerifyJobEndpointOutput, error) {
	job, err := s.tenantJob(ctx, input.JobID)
	if err != nil {
		if errors.Is(err, store.ErrJobNotFound) {
			return nil, huma.Error404NotFound("job not found")
		}
		return nil, internalError("failed to get job", err)
	}
	if err := requireProjectMatch(ctx, job.ProjectID); err != nil {
		return nil, huma.Error404NotFound("job not found")
	}
	if err := requireEnvironmentMatch(ctx, job.EnvironmentID); err != nil {
		return nil, huma.Error404NotFound("job not found")
	}
	s.emitInternalSecretBypassAuditIfProjectless(ctx, job.ProjectID, "verify_job_endpoint.project_match", "handleVerifyJobEndpoint", fieldJob, job.ID)
	if job.EndpointURL == "" {
		return nil, huma.Error400BadRequest("job has no endpoint_url configured")
	}

	testPayload := []byte(`{"type":"endpoint.test"}`)
	ts := strconv.FormatInt(time.Now().UTC().Unix(), 10)

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, job.EndpointURL, bytes.NewReader(testPayload))
	if err != nil {
		return nil, huma.Error400BadRequest("failed to build request: " + err.Error())
	}
	httpReq.Header.Set("Content-Type", mediaTypeJSON)
	httpReq.Header.Set("User-Agent", "Strait-Endpoint-Verify/1.0")
	httpReq.Header.Set("X-Strait-Timestamp", ts)
	if job.EndpointSigningSecret != "" {
		signingSecret, err := s.decryptEndpointSigningSecret(job.EndpointSigningSecret)
		if err != nil {
			return nil, internalError("failed to decrypt endpoint signing secret", err)
		}
		httpReq.Header.Set("X-Strait-Signature", straitcrypto.SignRequest([]byte(signingSecret), ts, "", testPayload))
	}

	// Re-validate the URL on every hop. Without CheckRedirect, the bare client
	// follows 3xx by default — an endpoint that registered as a public host can
	// return 302 to http://169.254.169.254/ (cloud metadata) and exfiltrate
	// IAM credentials. The SSRF guard at registration time only covers the
	// first hop; this one covers redirect targets.
	start := time.Now()
	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: httputil.NewExternalTransport(s.outboundGuard()),
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= maxTestCallRedirects {
				return errors.New("too many redirects")
			}
			if err := s.validateURL(req.Context(), req.URL.String()); err != nil {
				return fmt.Errorf("redirect blocked by ssrf guard: %w", err)
			}
			return nil
		},
	}
	resp, doErr := client.Do(httpReq)
	latencyMs := time.Since(start).Milliseconds()

	success := false
	statusCode := 0
	errMsg := ""

	if doErr != nil {
		errMsg = "connection to endpoint URL failed"
	} else {
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxTestResponseBytes))
		statusCode = resp.StatusCode
		success = resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices
	}

	slog.Info("job endpoint verify",
		fieldJobID, input.JobID,
		"endpoint_url_host", urlHost(job.EndpointURL),
		fieldSuccess, success,
		"status_code", statusCode,
		"actor", actorFromContext(ctx),
		fieldProjectID, projectIDFromContext(ctx),
	)
	s.emitAuditEvent(ctx, domain.AuditActionEndpointVerified, fieldJob, input.JobID, map[string]any{
		fieldJobID:          input.JobID,
		"endpoint_url_host": urlHost(job.EndpointURL),
		fieldSuccess:        success,
	})

	result := VerifyJobEndpointResult{
		Success:    success,
		StatusCode: statusCode,
		LatencyMs:  latencyMs,
		Error:      errMsg,
	}
	return &VerifyJobEndpointOutput{Body: result}, nil
}
