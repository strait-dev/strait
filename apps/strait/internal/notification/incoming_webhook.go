package notification

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

// incomingWebhookConfig is the channel config of a chat vendor's incoming webhook.
type incomingWebhookConfig struct {
	WebhookURL string `json:"webhook_url"`
}

// postIncomingWebhook posts one notification to a chat vendor's incoming
// webhook. vendor names it in errors; the URL is checked by guard before any
// request is built.
func postIncomingWebhook(
	ctx context.Context,
	client *http.Client,
	guard httputil.Guard,
	vendor string,
	channel *domain.NotificationChannel,
	payload func() ([]byte, error),
) error {
	var cfg incomingWebhookConfig
	if err := json.Unmarshal(channel.Config, &cfg); err != nil {
		return fmt.Errorf("parse %s config: %w", vendor, err)
	}
	if cfg.WebhookURL == "" {
		return errors.New(vendor + " webhook_url is empty")
	}
	if err := guard.Validate(ctx, cfg.WebhookURL); err != nil {
		return fmt.Errorf("%s webhook_url rejected: %w", vendor, err)
	}

	body, err := payload()
	if err != nil {
		return fmt.Errorf("marshal %s payload: %w", vendor, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.WebhookURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create %s request: %w", vendor, err)
	}
	req.Header.Set("Content-Type", "application/json")
	store.SetTraceHeaders(ctx, req.Header)

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("send %s notification: %s", vendor, sanitizeDeliveryError(err))
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("%s webhook returned status %d", vendor, resp.StatusCode)
	}

	return nil
}

// incomingWebhookClient keeps a caller's client, or builds one that follows no
// redirect and dials only what guard allows.
func incomingWebhookClient(client *http.Client, guard httputil.Guard) *http.Client {
	if client != nil {
		return client
	}
	return &http.Client{
		Timeout:   10 * time.Second,
		Transport: httputil.NewExternalTransport(guard),
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
