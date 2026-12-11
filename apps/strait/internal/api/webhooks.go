package api

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

type testWebhookRequest struct {
	URL    string `json:"url" validate:"required,url"`
	Secret string `json:"secret,omitempty"`
}

type TestWebhookInput struct {
	Body testWebhookRequest
}

type TestWebhookOutput struct {
	Body map[string]any
}

func (s *Server) handleTestWebhook(ctx context.Context, input *TestWebhookInput) (*TestWebhookOutput, error) {
	req := input.Body
	if err := s.validateURLWithTLS(ctx, req.URL, s.config.WebhookRequireTLS); err != nil {
		slog.Warn("webhook test URL rejected", "url", httputil.RedactURLForLog(req.URL), fieldError, err)
		return nil, huma.Error400BadRequest("invalid webhook URL")
	}
	httpReq, err := newTestWebhookRequest(ctx, req.URL, req.Secret)
	if err != nil {
		return nil, huma.Error400BadRequest("failed to create request: " + err.Error())
	}
	start := time.Now()
	client := s.testWebhookClient()
	resp, err := client.Do(httpReq)
	latencyMs := time.Since(start).Milliseconds()
	if err != nil {
		// Audit failed attempts too. SSRF-guard blocks and connection errors land
		// here; without this, an operator probing internal hosts (all rejected by
		// the guard) would leave no trace in the audit trail.
		s.emitAuditEvent(ctx, domain.AuditActionWebhookTested, "webhook", "", map[string]any{
			fieldURLHost: urlHost(req.URL),
			fieldSuccess: false,
			fieldError:   "connection_failed",
		})
		return &TestWebhookOutput{Body: map[string]any{
			fieldSuccess: false,
			fieldError:   "connection to webhook URL failed",
			"latency_ms": latencyMs,
		}}, nil
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxTestResponseBytes))

	s.emitAuditEvent(ctx, domain.AuditActionWebhookTested, "webhook", "", map[string]any{
		fieldURLHost:  urlHost(req.URL),
		"status_code": resp.StatusCode,
		fieldSuccess:  resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices,
	})

	return &TestWebhookOutput{Body: map[string]any{
		fieldSuccess:    resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices,
		"status_code":   resp.StatusCode,
		"latency_ms":    latencyMs,
		"response_body": string(body),
	}}, nil
}

// newTestWebhookRequest is the test delivery, signed when a secret is given.
func newTestWebhookRequest(ctx context.Context, target, secret string) (*http.Request, error) {
	testPayload, _ := json.Marshal(map[string]any{ //nolint:errchkjson // A string and a time always marshal.
		"type":      "webhook.test",
		"timestamp": time.Now().UTC(),
	})
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(testPayload))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", mediaTypeJSON)
	httpReq.Header.Set("User-Agent", "Strait-Webhook-Test/1.0")
	if secret != "" {
		signTestWebhook(httpReq, secret, testPayload)
	}
	return httpReq, nil
}

func signTestWebhook(httpReq *http.Request, secret string, body []byte) {
	ts := strconv.FormatInt(time.Now().UTC().Unix(), 10)
	payload := append([]byte(ts+"."), body...)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	sig := hex.EncodeToString(mac.Sum(nil))
	httpReq.Header.Set("X-Strait-Timestamp", ts)
	httpReq.Header.Set("X-Strait-Signature", "v1="+sig)
}

// testWebhookClient calls a webhook URL a caller supplied.
func (s *Server) testWebhookClient() *http.Client {
	// Re-validate the URL on every hop. Without CheckRedirect the bare http
	// client follows 3xx by default — a public attacker host can return 302
	// to http://169.254.169.254/ (cloud metadata) and exfiltrate IAM creds.
	// The SSRF guard at the entry point only covers the first hop; this
	// hook covers every redirect target.
	requireTLS := s.config != nil && s.config.WebhookRequireTLS
	return &http.Client{
		Timeout:   10 * time.Second,
		Transport: httputil.NewExternalTransport(s.outboundGuard()),
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= maxTestCallRedirects {
				return errors.New("too many redirects")
			}
			if err := s.validateURLWithTLS(req.Context(), req.URL.String(), requireTLS); err != nil {
				return fmt.Errorf("redirect blocked by ssrf guard: %w", err)
			}
			return nil
		},
	}
}

// urlHost parses a URL and returns only its host component. Returns empty
// string on parse failure. Used for audit events to avoid leaking query
// strings or path segments that may contain secrets.
func urlHost(rawURL string) string {
	if rawURL == "" {
		return ""
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return u.Host
}

type ReplayWebhookDeliveryInput struct {
	ID string `path:"id"`
}

type ReplayWebhookDeliveryOutput struct {
	Body any
}

func (s *Server) handleReplayWebhookDelivery(ctx context.Context, input *ReplayWebhookDeliveryInput) (*ReplayWebhookDeliveryOutput, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	original, err := s.webhookDeliveryStore().GetWebhookDeliveryScoped(ctx, scope, input.ID)
	if err != nil {
		return nil, lookupError(err, store.ErrWebhookDeliveryNotFound, "webhook delivery not found", "failed to get webhook delivery")
	}
	if original.JobID == "" && original.ProjectID == "" {
		return nil, huma.Error404NotFound("webhook delivery not found")
	}
	if err := s.verifyDeliveryProjectAccess(ctx, original); err != nil {
		if errors.Is(err, errProjectMismatch) || errors.Is(err, errEnvironmentMismatch) {
			return nil, huma.Error404NotFound("webhook delivery not found")
		}
		return nil, internalError("failed to get webhook delivery job", err)
	}
	replay, err := s.webhookDeliveryStore().ReplayWebhookDeliveryScoped(ctx, scope, input.ID)
	if err != nil {
		return nil, internalError("failed to create replay delivery", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionWebhookDeliveryReplayed, "webhook", input.ID, map[string]any{
		"original_delivery_id": input.ID,
		fieldJobID:             original.JobID,
	})

	return &ReplayWebhookDeliveryOutput{Body: sanitizeWebhookDeliveryResponsePtr(replay)}, nil
}
