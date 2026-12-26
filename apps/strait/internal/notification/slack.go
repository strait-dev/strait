package notification

import (
	"context"
	"net/http"

	"strait/internal/domain"
	"strait/internal/httputil"
)

// SlackSender sends notifications via Slack incoming webhooks.
type SlackSender struct {
	client *http.Client
	guard  httputil.Guard
}

var _ ChannelSender = (*SlackSender)(nil)

// NewSlackSender creates a new SlackSender with the given HTTP client. guard is
// the destination policy of the deployment; the zero value is strict.
func NewSlackSender(client *http.Client, guard httputil.Guard) *SlackSender {
	return &SlackSender{client: incomingWebhookClient(client, guard), guard: guard}
}

type slackConfig = incomingWebhookConfig

func (s *SlackSender) Send(ctx context.Context, channel *domain.NotificationChannel, delivery *domain.NotificationDelivery) error {
	return postIncomingWebhook(ctx, s.client, s.guard, "slack", channel, func() ([]byte, error) {
		return marshalSlackPayload(delivery.EventType, delivery.Payload)
	})
}
