package notification

import (
	"context"
	"net/http"

	"strait/internal/domain"
	"strait/internal/httputil"
)

// DiscordSender sends notifications via Discord webhooks.
type DiscordSender struct {
	client *http.Client
	guard  httputil.Guard
}

var _ ChannelSender = (*DiscordSender)(nil)

// NewDiscordSender creates a new DiscordSender with the given HTTP client. guard is
// the destination policy of the deployment; the zero value is strict.
func NewDiscordSender(client *http.Client, guard httputil.Guard) *DiscordSender {
	return &DiscordSender{client: incomingWebhookClient(client, guard), guard: guard}
}

type discordConfig = incomingWebhookConfig

func (d *DiscordSender) Send(ctx context.Context, channel *domain.NotificationChannel, delivery *domain.NotificationDelivery) error {
	return postIncomingWebhook(ctx, d.client, d.guard, "discord", channel, func() ([]byte, error) {
		return marshalDiscordPayload(delivery.EventType, delivery.Payload)
	})
}
