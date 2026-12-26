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
	"strconv"
	"strings"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/guard"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/publicid"
	"strait/internal/store"
)

const (
	webhookAttempts   = 3
	webhookRetryDelay = time.Second
	// webhookMaxRetryDelay bounds every wait, also the one a receiver asks for.
	webhookMaxRetryDelay = 4 * time.Second
)

// WebhookSender sends notifications via generic HTTP webhooks with HMAC-SHA256 signing.
type WebhookSender struct {
	client      *http.Client
	retryPolicy guard.RetryPolicy
	// destinations is the destination policy of the deployment; the zero value is
	// strict.
	destinations httputil.Guard
}

var _ ChannelSender = (*WebhookSender)(nil)

// WebhookSenderOption configures a WebhookSender.
type WebhookSenderOption func(*WebhookSender)

// WithWebhookRetryPolicy overrides the default retry policy, in a Worker for PagerDuty too. With the
// zero value a notification is sent once. If p has no RetryIf, the default one decides which answers are worth another attempt. The
// wait is that of p alone: the default policy honors Retry-After, p does so only if its Delay does.
func WithWebhookRetryPolicy(p guard.RetryPolicy) WebhookSenderOption {
	return func(w *WebhookSender) {
		if p.RetryIf == nil {
			p.RetryIf = webhookWorthRetrying
		}
		w.retryPolicy = p
	}
}

// WithAllowPrivateEndpoints allows a WebhookSender to target private
// endpoints. This should only be enabled for explicit private deployments or
// local development. A Worker takes its guard from NewWorker instead.
func WithAllowPrivateEndpoints(allow bool) WebhookSenderOption {
	return func(w *WebhookSender) { w.destinations = httputil.AllowPrivate(allow) }
}

// NewWebhookSender creates a new WebhookSender with the given HTTP client.
func NewWebhookSender(client *http.Client, opts ...WebhookSenderOption) *WebhookSender {
	w := &WebhookSender{retryPolicy: defaultWebhookRetry()}

	for _, opt := range opts {
		opt(w)
	}

	if client == nil {
		client = &http.Client{
			Timeout:   10 * time.Second,
			Transport: httputil.NewExternalTransport(w.destinations),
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

func (w *WebhookSender) Send(ctx context.Context, channel *domain.NotificationChannel, delivery *domain.NotificationDelivery) error {
	var cfg webhookConfig
	if err := json.Unmarshal(channel.Config, &cfg); err != nil {
		return fmt.Errorf("parse webhook config: %w", err)
	}
	if cfg.URL == "" {
		return errors.New("webhook url is empty")
	}
	if err := w.destinations.Validate(ctx, cfg.URL); err != nil {
		return fmt.Errorf("webhook url rejected: %w", err)
	}

	body := publicid.Object(delivery.Payload)
	if len(body) == 0 {
		body = []byte("{}")
	}

	return sendWithRetries(ctx, w.retryPolicy, "webhook", func(ctx context.Context) error {
		return w.post(ctx, &cfg, delivery, body)
	})
}

// sendWithRetries calls post until it succeeds or policy gives up, and names receiver in the error of a
// post that got no answer. The error holds no address of the receiver.
func sendWithRetries(ctx context.Context, policy guard.RetryPolicy, receiver string, post func(context.Context) error) error {
	// The error of the last attempt is the one to report, whatever ended the retries.
	var last error
	attempt := func(ctx context.Context) (tick.None, error) {
		last = post(ctx)
		return tick.None{}, last
	}
	if policy.Attempts >= 1 {
		attempt = guard.Retry(policy, attempt)
	}
	_, err := attempt(ctx)
	if err == nil {
		return nil
	}
	if last == nil { // an error that is not from an attempt
		last = err
	}
	if _, ok := errors.AsType[*receiverStatusError](last); ok {
		return last
	}
	return fmt.Errorf("send %s notification: %s", receiver, sanitizeDeliveryError(last))
}

// post sends body once. Any answer but a 2xx is a receiverStatusError.
func (w *WebhookSender) post(ctx context.Context, cfg *webhookConfig, delivery *domain.NotificationDelivery, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.URL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create webhook request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Event-Type", delivery.EventType)
	// Delivery is at least once: receivers drop repeats by this id, signed or not.
	deliveryID := publicid.Encode(domain.IDPrefixNotificationDelivery, delivery.ID)
	req.Header.Set("X-Strait-Delivery-Id", deliveryID)
	store.SetTraceHeaders(ctx, req.Header)

	if cfg.Secret != "" {
		timestamp := strconv.FormatInt(time.Now().UTC().Unix(), 10)
		if err := straitcrypto.SignWebhookRequest(req, []byte(cfg.Secret), body, deliveryID, timestamp); err != nil {
			return fmt.Errorf("sign webhook request: %w", err)
		}
	}

	return postOnce(w.client, req, "webhook")
}

// postOnce sends req. Any answer but a 2xx is a receiverStatusError that names receiver.
func postOnce(client *http.Client, req *http.Request, receiver string) error {
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	// Only the status and the headers are read. Closing here releases the connection on
	// every path, including the attempt that exhausts the retries.
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &receiverStatusError{receiver: receiver, status: resp.StatusCode, retryAfter: retryAfter(resp.Header, time.Now())}
	}
	return nil
}

// receiverStatusError is the answer of a receiver that did not take the notification.
type receiverStatusError struct {
	receiver string
	status   int
	// retryAfter is the wait the receiver asked for, or zero.
	retryAfter time.Duration
}

func (e *receiverStatusError) Error() string {
	return fmt.Sprintf("%s returned status %d", e.receiver, e.status)
}

// retryAfter reads a Retry-After header, in seconds or as a date. A value that is missing, malformed
// or in the past is zero, and none is above webhookMaxRetryDelay: the delivery is leased and holds one
// of the few slots of the worker while it waits.
func retryAfter(header http.Header, now time.Time) time.Duration {
	value := strings.TrimSpace(header.Get("Retry-After"))
	var wait time.Duration
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		// Cut before the multiplication, which a huge number would overflow.
		wait = time.Duration(min(seconds, int64(webhookMaxRetryDelay/time.Second))) * time.Second
	} else if at, err := http.ParseTime(value); err == nil {
		wait = at.Sub(now)
	}
	return min(max(wait, 0), webhookMaxRetryDelay)
}

// defaultWebhookRetry tries three times, after one and two seconds, or later if the receiver asks for
// it.
func defaultWebhookRetry() guard.RetryPolicy {
	return guard.RetryPolicy{
		Attempts: webhookAttempts,
		Backoff:  tick.Backoff{Min: webhookRetryDelay, Max: webhookMaxRetryDelay},
		Delay: func(attempt int, err error) time.Duration {
			wait := min(webhookRetryDelay<<(attempt-1), webhookMaxRetryDelay)
			if answer, ok := errors.AsType[*receiverStatusError](err); ok {
				wait = max(wait, answer.retryAfter)
			}
			return wait
		},
		RetryIf: webhookWorthRetrying,
	}
}

// webhookWorthRetrying is false for an answer that a repeat cannot change.
func webhookWorthRetrying(err error) bool {
	answer, ok := errors.AsType[*receiverStatusError](err)
	return !ok || answer.status == http.StatusTooManyRequests || answer.status >= http.StatusInternalServerError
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
