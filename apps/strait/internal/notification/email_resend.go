package notification

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"strait/internal/store"
)

const (
	// DefaultResendBaseURL is the Resend REST API root.
	DefaultResendBaseURL = "https://api.resend.com"

	resendSendPath       = "/emails"
	resendRequestTimeout = 15 * time.Second
	// resendMaxErrorBody caps how much of a provider error body is read, so a
	// misbehaving endpoint cannot grow an error string without bound.
	resendMaxErrorBody = 512
)

// ErrEmailTransportNotConfigured is the failure reason recorded on an email
// delivery when the server has no email transport. It is also the message the
// API returns when an email channel is created on such a server.
var ErrEmailTransportNotConfigured = errors.New("email transport is not configured: set RESEND_API_KEY")

// ErrEmailAPIKeyMissing is returned when a Resend client is built without an
// API key.
var ErrEmailAPIKeyMissing = errors.New("email api key is required")

// ResendClient is the EmailClient that sends plain-text email through the
// Resend HTTP API. It passes EmailMessage.IdempotencyKey as the Idempotency-Key
// header, so a retried delivery sends once.
type ResendClient struct {
	apiKey  string
	baseURL string
	http    *http.Client
}

var _ EmailClient = (*ResendClient)(nil)

// ResendOption customizes a ResendClient.
type ResendOption func(*ResendClient)

// WithResendBaseURL overrides the API root. It exists for tests and for
// regional or proxy endpoints.
func WithResendBaseURL(baseURL string) ResendOption {
	return func(c *ResendClient) {
		c.baseURL = strings.TrimRight(baseURL, "/")
	}
}

// WithResendHTTPClient replaces the HTTP client.
func WithResendHTTPClient(client *http.Client) ResendOption {
	return func(c *ResendClient) {
		if client != nil {
			c.http = client
		}
	}
}

// NewResendClient builds a Resend transport. It returns ErrEmailAPIKeyMissing
// when apiKey is empty.
func NewResendClient(apiKey string, opts ...ResendOption) (*ResendClient, error) {
	if strings.TrimSpace(apiKey) == "" {
		return nil, ErrEmailAPIKeyMissing
	}
	c := &ResendClient{
		apiKey:  apiKey,
		baseURL: DefaultResendBaseURL,
		http:    &http.Client{Timeout: resendRequestTimeout},
	}
	for _, opt := range opts {
		opt(c)
	}
	return c, nil
}

type resendRequest struct {
	From    string   `json:"from"`
	To      []string `json:"to"`
	Subject string   `json:"subject"`
	Text    string   `json:"text"`
}

// Send posts one message to Resend. A non-2xx answer is an error; the API key
// never appears in the returned error.
func (c *ResendClient) Send(ctx context.Context, msg EmailMessage) error {
	if len(msg.To) == 0 {
		return errors.New("email recipient list is empty")
	}
	body, err := json.Marshal(resendRequest{
		From:    msg.From,
		To:      msg.To,
		Subject: msg.Subject,
		Text:    msg.Text,
	})
	if err != nil {
		return fmt.Errorf("encode email request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+resendSendPath, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build email request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("Content-Type", "application/json")
	store.SetTraceHeaders(ctx, req.Header)
	if msg.IdempotencyKey != "" {
		req.Header.Set("Idempotency-Key", msg.IdempotencyKey)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		// The transport error can echo the request URL but never the headers.
		return fmt.Errorf("resend request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, resendMaxErrorBody))
		return nil
	}

	detail, _ := io.ReadAll(io.LimitReader(resp.Body, resendMaxErrorBody))
	return fmt.Errorf("resend returned status %d: %s", resp.StatusCode, strings.TrimSpace(string(detail)))
}
