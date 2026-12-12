package notification

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestSecurityNotificationInjection pins how event text that a client
// controls is carried into Slack, Discord, and email messages.
func TestSecurityNotificationInjection(t *testing.T) {
	t.Parallel()

	t.Run("SEC-070 Slack control syntax in event text is escaped", func(t *testing.T) {
		t.Parallel()

		payload := []byte(`{"error":"<!channel> <!here> <@U123ABC> <#C123|general> <https://evil.example/login|Reset your password> & more"}`)
		body, err := marshalSlackPayload("run.failed", payload)
		require.NoError(t, err)

		var msg slackPayload
		require.NoError(t, json.Unmarshal(body, &msg))
		assert.NotContains(t, msg.Text, "<", "no raw angle bracket reaches Slack")
		assert.NotContains(t, msg.Text, ">", "no raw angle bracket reaches Slack")
		assert.Contains(t, msg.Text, "&lt;!channel&gt;")
		assert.Contains(t, msg.Text, "&lt;https://evil.example/login|Reset your password&gt;")
		assert.Contains(t, msg.Text, "&amp; more")
	})

	t.Run("SEC-070 Discord mentions in event text do not ping anyone", func(t *testing.T) {
		t.Parallel()

		payload := []byte(`{"error":"@everyone @here <@123456789> <@&987654321>"}`)
		body, err := marshalDiscordPayload("run.failed", payload)
		require.NoError(t, err)

		var raw map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(body, &raw))
		assert.JSONEq(t, `{"parse":[]}`, string(raw["allowed_mentions"]), "an empty parse list disables every mention")
	})

	t.Run("SEC-070 a line break in an email subject cannot start a new header", func(t *testing.T) {
		t.Parallel()

		for name, delivery := range map[string]*domain.NotificationDelivery{
			"event type in a generic subject": {
				ID: "d-1", EventType: "run.failed\r\nBcc: attacker@example.com", Payload: json.RawMessage(`{"run_id":"r-1"}`),
			},
			"severity in a cost anomaly subject": {
				ID: "d-2", EventType: domain.NotificationEventCostAnomaly,
				Payload: json.RawMessage(`{"severity":"high\nBcc: attacker@example.com","spike_ratio":2}`),
			},
			"unicode line separators": {
				ID: "d-3", EventType: "run.failed Bcc: attacker@example.com", Payload: json.RawMessage(`{}`),
			},
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()

				mock := &mockNotificationEmailClient{}
				sender := NewEmailSenderWithClient(mock, "alerts@strait.dev")
				channel := &domain.NotificationChannel{Config: json.RawMessage(`{"to":"user@example.com"}`)}

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				require.NoError(t, sender.Send(ctx, channel, delivery))
				require.Len(t, mock.calls, 1)
				assert.False(t, strings.ContainsAny(mock.calls[0].Subject, "\r\n  "), "subject %q", mock.calls[0].Subject)
				assert.Equal(t, []string{"user@example.com"}, mock.calls[0].To)
			})
		}
	})

	t.Run("SEC-070 a recipient address with a line break is refused", func(t *testing.T) {
		t.Parallel()

		mock := &mockNotificationEmailClient{}
		sender := NewEmailSenderWithClient(mock, "alerts@strait.dev")
		channel := &domain.NotificationChannel{Config: json.RawMessage(`{"to":"user@example.com\r\nBcc: attacker@example.com"}`)}

		err := sender.Send(context.Background(), channel, &domain.NotificationDelivery{ID: "d-4", EventType: "run.failed", Payload: json.RawMessage(`{}`)})
		require.Error(t, err)
		assert.Empty(t, mock.calls, "nothing is sent")
	})

	t.Run("SEC-070 markup in an email body stays literal text in a plain-text message", func(t *testing.T) {
		t.Parallel()

		mock := &mockNotificationEmailClient{}
		sender := NewEmailSenderWithClient(mock, "alerts@strait.dev")
		channel := &domain.NotificationChannel{Config: json.RawMessage(`{"to":"user@example.com"}`)}

		payload := json.RawMessage(`{"error":"<img src=x onerror=alert(1)><a href=\"https://evil.example\">click</a>"}`)
		require.NoError(t, sender.Send(context.Background(), channel, &domain.NotificationDelivery{ID: "d-5", EventType: "run.failed", Payload: payload}))
		require.Len(t, mock.calls, 1)
		assert.Contains(t, mock.calls[0].Text, `<img src=x onerror=alert(1)>`, "the body is plain text, so markup is data")
	})
}
