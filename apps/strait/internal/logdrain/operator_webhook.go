package logdrain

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

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/publicid"
)

// operatorResponseDrainLimit bounds what is read to reuse a connection.
const operatorResponseDrainLimit = 4 << 10

const (
	operatorWebhookTimeout  = 10 * time.Second
	operatorWebhookAttempts = 3
	operatorWebhookBackoff  = time.Second
)

var newOperatorWebhookTransport = httputil.NewExternalTransport

// OperatorWebhook posts alerts to the URL the operator configured. Such a URL
// usually carries its own secret, so no error names it.
type OperatorWebhook struct {
	endpoint string
	client   *http.Client
	backoff  time.Duration
}

// NewOperatorWebhook returns a sender to endpoint. Like the audit log drain it
// refuses private addresses and follows no redirect.
func NewOperatorWebhook(endpoint string) *OperatorWebhook {
	return &OperatorWebhook{
		endpoint: endpoint,
		client: &http.Client{
			Timeout:   operatorWebhookTimeout,
			Transport: newOperatorWebhookTransport(httputil.Strict()),
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		backoff: operatorWebhookBackoff,
	}
}

// ProjectDeleteRequested posts one alert about a project delete, trying a few
// times. text is the field chat webhooks show.
func (w *OperatorWebhook) ProjectDeleteRequested(ctx context.Context, deleted domain.ProjectDelete) error {
	eraseAfter := deleted.EraseAfter().UTC().Format(time.RFC3339)
	projectID := publicid.Encode(domain.IDPrefixProject, deleted.ProjectID)
	body, err := json.Marshal(map[string]string{
		"event":           domain.AuditActionProjectDeleteRequested,
		"project_id":      projectID,
		"organization_id": deleted.OrgID,
		"deleted_at":      deleted.DeletedAt.UTC().Format(time.RFC3339),
		"erase_after":     eraseAfter,
		"text": "Strait: project " + projectID + " was deleted. Its audit log can be erased after " +
			eraseAfter + " unless the project is revived or a legal hold is placed.",
	})
	if err != nil {
		return fmt.Errorf("operator webhook: %w", err)
	}
	timer := time.NewTimer(0)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()
	for attempt := 1; ; attempt++ {
		err = w.post(ctx, body)
		if err == nil {
			return nil
		}
		if attempt == operatorWebhookAttempts {
			return fmt.Errorf("operator webhook: %w", err)
		}
		timer.Reset(time.Duration(attempt) * w.backoff)
		select {
		case <-ctx.Done():
			return fmt.Errorf("operator webhook: %w", ctx.Err())
		case <-timer.C:
		}
	}
}

func (w *OperatorWebhook) post(ctx context.Context, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.endpoint, bytes.NewReader(body))
	if err != nil {
		return errors.New("build request: the configured URL is not valid")
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := w.client.Do(req)
	if err != nil {
		if urlErr, ok := errors.AsType[*url.Error](err); ok {
			return urlErr.Err
		}
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, operatorResponseDrainLimit))
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("the receiver answered %d", resp.StatusCode)
	}
	return nil
}
