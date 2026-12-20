package rest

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
	"github.com/samber/lo"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

// SetJobEndpointRequest is the request body for setting a job's HTTP endpoint.
type SetJobEndpointRequest struct {
	EndpointURL         *string `json:"endpoint_url,omitempty" patch:"set" validate:"omitempty,url"`
	FallbackEndpointURL *string `json:"fallback_endpoint_url,omitempty" validate:"omitempty,len=0|url"`
	// RotateSigningSecret, when true, generates a fresh HMAC signing secret for
	// the job and returns it once in the response. When false (default), the
	// existing signing secret is preserved. URL-only updates do not rotate.
	RotateSigningSecret bool `json:"rotate_signing_secret,omitempty"`
}

// SetJobEndpointInput is the typed input for the set-endpoint route.
type SetJobEndpointInput struct {
	JobID string `path:"job_id"`
	Body  SetJobEndpointRequest
}

// SetJobEndpointResponse is the response body for the set-endpoint route.
type SetJobEndpointResponse struct {
	Job *Job `json:"job"`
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
	JobID string `path:"job_id"`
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
//nolint:maintidx // The SSRF guard and the endpoint write stay in one place.
func (s *Server) handleSetJobEndpoint(ctx context.Context, input *SetJobEndpointInput) (*SetJobEndpointOutput, error) {
	if err := s.checkJobEndpointURLs(ctx, input); err != nil {
		return nil, err
	}

	job, err := s.ownedJob(ctx, input.JobID)
	if err != nil {
		return nil, err
	}
	s.emitInternalSecretBypassAuditIfProjectless(ctx, job.ProjectID, "set_job_endpoint.project_match", "handleSetJobEndpoint", fieldJob, job.ID)
	next := addressOf(job)
	setTo(&next.endpointURL, input.Body.EndpointURL)
	setTo(&next.fallbackURL, input.Body.FallbackEndpointURL)
	if err := s.requireSecretsWriteToEdit(ctx, job, next); err != nil {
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
	if err := s.jobStore().UpdateJobEndpoint(ctx, scope, input.JobID, next.endpointURL, next.fallbackURL, signingSecret); err != nil {
		if errors.Is(err, store.ErrJobNotFound) {
			return nil, huma.Error404NotFound("job not found")
		}
		return nil, internalError("failed to update job endpoint", err)
	}

	slog.Info("job endpoint set",
		fieldJobID, input.JobID,
		"endpoint_url_host", urlHost(next.endpointURL),
		"rotated_signing_secret", input.Body.RotateSigningSecret,
		"actor", actorFromContext(ctx),
		fieldProjectID, projectIDFromContext(ctx),
	)
	s.emitAuditEvent(ctx, domain.AuditActionEndpointSet, fieldJob, input.JobID, map[string]any{
		fieldJobID:               input.JobID,
		"endpoint_url_host":      urlHost(next.endpointURL),
		"rotated_signing_secret": input.Body.RotateSigningSecret,
	})

	updated, err := s.tenantJob(ctx, input.JobID)
	if err != nil {
		return nil, internalError("failed to get updated job", err)
	}

	return &SetJobEndpointOutput{Body: &SetJobEndpointResponse{
		Job:           redactedJob(updated),
		SigningSecret: plaintextSecret,
	}}, nil
}

// checkJobEndpointURLs refuses an address that the guard against private addresses refuses. An empty one clears it.
func (s *Server) checkJobEndpointURLs(ctx context.Context, input *SetJobEndpointInput) error {
	for _, named := range []struct{ field, address string }{
		{"endpoint_url", lo.FromPtr(input.Body.EndpointURL)},
		{"fallback_endpoint_url", lo.FromPtr(input.Body.FallbackEndpointURL)},
	} {
		if named.address == "" {
			continue
		}
		if err := s.validateEndpointURL(ctx, named.address); err != nil {
			slog.Warn(named.field+" failed SSRF validation",
				"url", httputil.RedactURLForLog(named.address),
				"err", err.Error(),
				"actor", actorFromContext(ctx),
				fieldProjectID, projectIDFromContext(ctx),
			)
			return huma.Error400BadRequest(named.field + " failed validation")
		}
	}
	return nil
}

// jobAddress is where the calls of a job go, and with them the job's secrets.
type jobAddress struct {
	endpointURL, fallbackURL, environmentID string
	workerMode                              bool
}

func addressOf(job *domain.Job) jobAddress {
	return jobAddress{
		endpointURL: job.EndpointURL, fallbackURL: job.FallbackEndpointURL, environmentID: job.EnvironmentID,
		workerMode: job.ExecutionMode == domain.ExecutionModeWorker,
	}
}

// requireSecretsWriteToEdit refuses an edit that moves a job that has secrets to another endpoint
// or environment, or from worker to HTTP mode, unless the caller may write secrets. Only an HTTP
// call carries the job's secrets, so a move to worker mode sends them nowhere.
func (s *Server) requireSecretsWriteToEdit(ctx context.Context, job *domain.Job, next jobAddress) error {
	current := addressOf(job)
	switch {
	case current.endpointURL != next.endpointURL || current.fallbackURL != next.fallbackURL:
		return s.requireSecretsWriteOfJob(ctx, job, "changing endpoint for a job with attached secrets requires secrets:write")
	case current.environmentID != next.environmentID:
		return s.requireSecretsWriteOfJob(ctx, job, "changing environment for a job with attached secrets requires secrets:write")
	case current.workerMode && !next.workerMode:
		return s.requireSecretsWriteOfJob(ctx, job, "changing execution mode to http for a job with attached secrets requires secrets:write")
	default:
		return nil
	}
}

// requireSecretsWriteToRunVersion refuses to run an older version of a job that has secrets when
// that version calls another endpoint than the job does now, unless the caller may write secrets.
// Such a run carries the secrets the job has now.
func (s *Server) requireSecretsWriteToRunVersion(ctx context.Context, job, versioned *domain.Job) error {
	current, old := addressOf(job), addressOf(versioned)
	sameCalls := !current.workerMode && current.endpointURL == old.endpointURL && current.fallbackURL == old.fallbackURL
	if old.workerMode || sameCalls {
		return nil
	}
	return s.requireSecretsWriteOfJob(ctx, job,
		"running a version that calls another endpoint for a job with attached secrets requires secrets:write")
}

// requireSecretsWriteOfJob refuses, with refusal, a caller who may not write secrets when the job
// has one. A secret of any environment counts, because the job can be moved to that environment.
func (s *Server) requireSecretsWriteOfJob(ctx context.Context, job *domain.Job, refusal string) error {
	if s.hasProjectPermission(ctx, domain.PermissionSecretsWrite) {
		return nil
	}
	scope, err := requestProjectScope(job.ProjectID)
	if err != nil {
		return err
	}
	secrets, err := s.jobSecretStore().ListJobSecrets(ctx, scope, job.ID, "", 1, nil)
	if err != nil {
		return internalError("failed to check job secrets", fmt.Errorf("job %s: %w", job.ID, err))
	}
	if len(secrets) > 0 {
		return huma.Error403Forbidden(refusal)
	}
	return nil
}

// setJobWebhookURL points the completion webhook of job at rawURL, or at nothing.
func (s *Server) setJobWebhookURL(ctx context.Context, job *domain.Job, rawURL string) error {
	if rawURL != "" {
		if err := s.validateWebhookURL(ctx, rawURL); err != nil {
			return huma.Error400BadRequest("invalid webhook_url: " + err.Error())
		}
	}
	job.WebhookURL = rawURL
	return nil
}

// What a test call to a caller's URL follows and reads.
const (
	maxTestCallRedirects = 3
	maxTestResponseBytes = 4096
)

// handleVerifyJobEndpoint sends a signed HMAC test ping to the job's stored
// endpoint URL and returns the outcome. Mirrors handleTestWebhook, and like it runs
// outside the request transaction (isCustomerTestCallPath), so it holds no database
// connection while the customer answers.
//
//nolint:maintidx // The SSRF guard and the outbound call stay in one place.
func (s *Server) handleVerifyJobEndpoint(ctx context.Context, input *VerifyJobEndpointInput) (*VerifyJobEndpointOutput, error) {
	job, err := s.ownedJob(ctx, input.JobID)
	if err != nil {
		return nil, err
	}
	s.emitInternalSecretBypassAuditIfProjectless(ctx, job.ProjectID, "verify_job_endpoint.project_match", "handleVerifyJobEndpoint", fieldJob, job.ID)
	if job.EndpointURL == "" {
		return nil, huma.Error400BadRequest("job has no endpoint_url configured")
	}
	if err := s.validateEndpointURL(ctx, job.EndpointURL); err != nil {
		slog.Warn("job endpoint verify: stored endpoint_url failed validation",
			fieldJobID, input.JobID,
			"endpoint_url", httputil.RedactURLForLog(job.EndpointURL),
			fieldError, err,
		)
		return nil, huma.Error400BadRequest("endpoint_url failed validation")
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
	// follows 3xx by default: an endpoint that registered as a public host can
	// return 302 to http://169.254.169.254/ (cloud metadata) and exfiltrate
	// IAM credentials. The SSRF guard at registration time only covers the
	// first hop; this one covers redirect targets.
	start := time.Now()
	client := &http.Client{
		Timeout:       10 * time.Second,
		Transport:     httputil.NewExternalTransport(s.outboundGuard()),
		CheckRedirect: s.checkVerifyEndpointRedirect,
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

// checkVerifyEndpointRedirect applies the same endpoint rules on every hop as
// on the stored URL, including ENDPOINT_REQUIRE_TLS, so a redirect cannot
// downgrade a verified endpoint to plaintext.
func (s *Server) checkVerifyEndpointRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= maxTestCallRedirects {
		return errors.New("too many redirects")
	}
	if err := s.validateEndpointURL(req.Context(), req.URL.String()); err != nil {
		return fmt.Errorf("redirect blocked by endpoint guard: %w", err)
	}
	return nil
}
