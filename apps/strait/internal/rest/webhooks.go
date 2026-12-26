package rest

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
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

// testedWebhook is what the address answered to a test delivery.
type testedWebhook struct {
	Success      bool    `json:"success" doc:"Whether the address answered with a 2xx status"`
	StatusCode   int     `json:"status_code,omitempty"`
	LatencyMs    int64   `json:"latency_ms"`
	ResponseBody *string `json:"response_body,omitempty"`
	Error        string  `json:"error,omitempty" doc:"Why no answer came"`
}

type TestWebhookOutput struct {
	Body testedWebhook
}

// TestWebhookSubscriptionInput names the saved subscription a test delivery goes to.
type TestWebhookSubscriptionInput struct {
	ID string `path:"webhook_subscription_id" doc:"Webhook subscription ID"`
}

func (s *Server) handleTestWebhook(ctx context.Context, input *TestWebhookInput) (*TestWebhookOutput, error) {
	return s.sendTestWebhook(ctx, input.Body.URL, input.Body.Secret, "")
}

// handleTestWebhookSubscription sends the test delivery to a saved
// subscription's stored URL, signed with its stored secret. The API returns a
// stored URL as scheme and host only, so a saved webhook cannot be tested by
// handing its URL back to handleTestWebhook.
func (s *Server) handleTestWebhookSubscription(ctx context.Context, input *TestWebhookSubscriptionInput) (*TestWebhookOutput, error) {
	if err := requireProjectWideWebhookAccess(ctx); err != nil {
		return nil, err
	}
	sub, err := ownedWebhookSubscription(ctx, s.webhookSubscriptionStore(), input.ID)
	if err != nil {
		return nil, err
	}
	secret, err := s.webhookSubscriptionSigningSecret(sub.Secret)
	if err != nil {
		return nil, internalError("webhook signing secret unavailable", err)
	}
	return s.sendTestWebhook(ctx, sub.WebhookURL, secret, sub.ID)
}

// webhookSubscriptionSigningSecret opens a stored subscription secret, which is
// the base64 of its ciphertext. The SSRF guard still checks the stored URL on
// every test, since a row can predate the guard or a tightened setting.
func (s *Server) webhookSubscriptionSigningSecret(stored string) (string, error) {
	if stored == "" {
		return "", nil
	}
	if s.encryptor == nil {
		return "", errors.New("webhook secret encryption is not configured")
	}
	ciphertext, err := base64.StdEncoding.DecodeString(stored)
	if err != nil {
		return "", fmt.Errorf("decode webhook secret: %w", err)
	}
	plain, err := s.encryptor.Decrypt(ciphertext)
	if err != nil {
		return "", fmt.Errorf("decrypt webhook secret: %w", err)
	}
	return string(plain), nil
}

// sendTestWebhook sends the test delivery to target after the SSRF guard
// passes it. subscriptionID names the saved subscription in the audit entry,
// and is empty for a URL the caller typed.
func (s *Server) sendTestWebhook(ctx context.Context, target, secret, subscriptionID string) (*TestWebhookOutput, error) {
	if err := s.validateWebhookURL(ctx, target); err != nil {
		slog.Warn("webhook test URL rejected", "url", httputil.RedactURLForLog(target), fieldError, err)
		return nil, huma.Error400BadRequest("invalid webhook URL")
	}
	httpReq, err := newTestWebhookRequest(ctx, target, secret)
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
		s.emitAuditEvent(ctx, domain.AuditActionWebhookTested, "webhook", subscriptionID, map[string]any{
			fieldURLHost: urlHost(target),
			fieldSuccess: false,
			fieldError:   "connection_failed",
		})
		return &TestWebhookOutput{Body: testedWebhook{Error: "connection to webhook URL failed", LatencyMs: latencyMs}}, nil
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxTestResponseBytes))

	s.emitAuditEvent(ctx, domain.AuditActionWebhookTested, "webhook", subscriptionID, map[string]any{
		fieldURLHost:  urlHost(target),
		"status_code": resp.StatusCode,
		fieldSuccess:  resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices,
	})

	return &TestWebhookOutput{Body: testedWebhook{
		Success:      resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices,
		StatusCode:   resp.StatusCode,
		LatencyMs:    latencyMs,
		ResponseBody: new(string(body)),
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
	// client follows 3xx by default: a public attacker host can return 302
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
	ID string `path:"webhook_delivery_id"`
}

type ReplayWebhookDeliveryOutput struct {
	Body *WebhookDelivery
}

func (s *Server) handleReplayWebhookDelivery(ctx context.Context, input *ReplayWebhookDeliveryInput) (*ReplayWebhookDeliveryOutput, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	original, err := s.webhookDeliveryStore().GetWebhookDeliveryScoped(ctx, scope, input.ID)
	if err != nil {
		return nil, lookupError(err, store.ErrWebhookDeliveryNotFound, "delivery not found", "failed to get webhook delivery")
	}
	if original.JobID == "" && original.ProjectID == "" {
		return nil, huma.Error404NotFound("delivery not found")
	}
	if err := s.verifyDeliveryProjectAccess(ctx, original); err != nil {
		if errors.Is(err, errProjectMismatch) || errors.Is(err, errEnvironmentMismatch) {
			return nil, huma.Error404NotFound("delivery not found")
		}
		return nil, internalError("failed to get webhook delivery job", err)
	}
	replay, err := s.webhookDeliveryStore().ReplayWebhookDeliveryScoped(ctx, scope, input.ID)
	if errors.Is(err, store.ErrWebhookDeliveryUnsubscribed) {
		return nil, huma.Error409Conflict(deliveryUnsubscribed)
	}
	if errors.Is(err, store.ErrWebhookDeliverySubscriptionOff) {
		return nil, huma.Error409Conflict(deliverySubscriptionOff)
	}
	if err != nil {
		return nil, lookupError(err, store.ErrWebhookDeliveryNotFound, "delivery not found", "failed to create replay delivery")
	}

	s.emitAuditEvent(ctx, domain.AuditActionWebhookDeliveryReplayed, "webhook", input.ID, map[string]any{
		"original_delivery_id": input.ID,
		fieldJobID:             original.JobID,
	})

	return &ReplayWebhookDeliveryOutput{Body: newWebhookDelivery(sanitizeWebhookDeliveryResponsePtr(replay))}, nil
}
