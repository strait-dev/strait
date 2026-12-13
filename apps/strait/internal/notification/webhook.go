package notification

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/failsafe-go/failsafe-go"
	"github.com/failsafe-go/failsafe-go/retrypolicy"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/httputil"
)

const webhookMaxRetryDelay = 4 * time.Second

// WebhookSender sends notifications via generic HTTP webhooks with HMAC-SHA256 signing.
type WebhookSender struct {
	client      *http.Client
	retryPolicy failsafe.Policy[*http.Response]
	// guard is the destination policy of the deployment; the zero value is
	// strict.
	guard httputil.Guard
}

// WebhookSenderOption configures a WebhookSender.
type WebhookSenderOption func(*WebhookSender)

// WithWebhookRetryPolicy overrides the default retry policy.
func WithWebhookRetryPolicy(p failsafe.Policy[*http.Response]) WebhookSenderOption {
	return func(w *WebhookSender) { w.retryPolicy = p }
}

// WithAllowPrivateEndpoints allows a WebhookSender to target private
// endpoints. This should only be enabled for explicit private deployments or
// local development. A Worker takes its guard from NewWorker instead.
func WithAllowPrivateEndpoints(allow bool) WebhookSenderOption {
	return func(w *WebhookSender) { w.guard = httputil.AllowPrivate(allow) }
}

// NewWebhookSender creates a new WebhookSender with the given HTTP client.
func NewWebhookSender(client *http.Client, opts ...WebhookSenderOption) *WebhookSender {
	//nolint:bodyclose // failsafe's generic policy builder holds no response
	w := &WebhookSender{
		retryPolicy: retrypolicy.NewBuilder[*http.Response]().
			WithMaxRetries(2).
			WithBackoff(time.Second, webhookMaxRetryDelay).
			HandleIf(func(resp *http.Response, err error) bool {
				if err != nil {
					return true
				}
				return resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
			}).
			Build(),
	}

	for _, opt := range opts {
		opt(w)
	}

	if client == nil {
		client = &http.Client{
			Timeout:   10 * time.Second,
			Transport: httputil.NewExternalTransport(w.guard),
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	w.client = client

	return w
}

type webhookConfig struct {
	URL    string `json:"url"`
	Secret string `json:"secret"`
}

//nolint:cyclop,gocognit,gocyclo,maintidx // validate, sign, send and classify, in order
func (w *WebhookSender) Send(ctx context.Context, channel *domain.NotificationChannel, delivery *domain.NotificationDelivery) error {
	var cfg webhookConfig
	if err := json.Unmarshal(channel.Config, &cfg); err != nil {
		return fmt.Errorf("parse webhook config: %w", err)
	}
	if cfg.URL == "" {
		return errors.New("webhook url is empty")
	}
	if err := w.guard.Validate(ctx, cfg.URL); err != nil {
		return fmt.Errorf("webhook url rejected: %w", err)
	}

	body := delivery.Payload
	if len(body) == 0 {
		body = []byte("{}")
	}

	doOnce := func() (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.URL, bytes.NewReader(body))
		if err != nil {
			return nil, fmt.Errorf("create webhook request: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Event-Type", delivery.EventType)
		// Delivery is at least once: receivers drop repeats by this id, signed or not.
		req.Header.Set("X-Strait-Delivery-Id", delivery.ID)

		if cfg.Secret != "" {
			timestamp := time.Now().UTC().Format(time.RFC3339)
			if err := straitcrypto.SignWebhookRequest(req, []byte(cfg.Secret), body, delivery.ID, timestamp); err != nil {
				return nil, fmt.Errorf("sign webhook request: %w", err)
			}
		}

		resp, err := w.client.Do(req)
		if err != nil {
			return nil, err
		}
		// Only the status is read. Closing here releases the connection on
		// every path, including the attempt that exhausts the retries.
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp, nil
	}

	var resp *http.Response
	var err error

	if w.retryPolicy != nil {
		//nolint:bodyclose // doOnce closes every response it returns
		resp, err = failsafe.With[*http.Response](w.retryPolicy).
			WithContext(ctx).
			GetWithExecution(func(failsafe.Execution[*http.Response]) (*http.Response, error) {
				return doOnce()
			})
	} else {
		resp, err = doOnce() //nolint:bodyclose // doOnce closes every response it returns
	}

	if err != nil {
		return fmt.Errorf("send webhook notification: %s", sanitizeWebhookError(err))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("webhook returned status %d", resp.StatusCode)
	}

	return nil
}

func sanitizeWebhookError(err error) string {
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		if urlErr.Err != nil {
			if _, ok := errors.AsType[*url.Error](urlErr.Err); ok {
				return sanitizeWebhookError(urlErr.Err)
			}
			return fmt.Sprintf("%s: %v", urlErr.Op, urlErr.Err)
		}
		return urlErr.Op
	}
	return err.Error()
}
