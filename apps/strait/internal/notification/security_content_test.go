package notification

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestSecurityNotificationContent pins that a notification repeats an event's
// ids and status, and never an unbounded copy of the data behind it.
func TestSecurityNotificationContent(t *testing.T) {
	t.Parallel()

	big := strings.Repeat("SECRET-BODY-", 4000)
	// Field order matches the run notification payload: ids first, error last.
	payload := []byte(`{"event_type":"run.failed","run_id":"run-1","status":"failed","error":"` + big + `"}`)

	t.Run("SEC-035 a slack message carries the event and cuts a huge payload", func(t *testing.T) {
		t.Parallel()

		body, err := marshalSlackPayload("run.failed", payload)
		require.NoError(t, err)
		var msg slackPayload
		require.NoError(t, json.Unmarshal(body, &msg))
		assert.Contains(t, msg.Text, "run.failed")
		assert.Contains(t, msg.Text, "run-1")
		assert.Contains(t, msg.Text, notificationTruncatedMarker)
		assert.LessOrEqual(t, len(msg.Text), maxNotificationPayloadBytes+64)
		assert.Less(t, strings.Count(msg.Text, "SECRET-BODY-"), 200)
	})

	t.Run("SEC-035 a discord message carries the event and cuts a huge payload", func(t *testing.T) {
		t.Parallel()

		body, err := marshalDiscordPayload("run.failed", payload)
		require.NoError(t, err)
		var msg discordPayload
		require.NoError(t, json.Unmarshal(body, &msg))
		assert.Contains(t, msg.Content, "run-1")
		assert.LessOrEqual(t, len(msg.Content), maxNotificationPayloadBytes+64)
	})

	t.Run("SEC-035 a pagerduty alert carries the event and cuts a huge payload", func(t *testing.T) {
		t.Parallel()

		body, err := marshalPagerDutyEvent("key", &domain.NotificationDelivery{ID: "del-1", EventType: "run.failed", Payload: payload})
		require.NoError(t, err)
		var msg pagerDutyEvent
		require.NoError(t, json.Unmarshal(body, &msg))
		assert.Equal(t, "Strait run.failed", msg.Payload.Summary[:len("Strait run.failed")])
		assert.Contains(t, msg.Payload.CustomDetails.Event, "run-1")
		assert.LessOrEqual(t, len(msg.Payload.CustomDetails.Event), maxNotificationPayloadBytes+64)
	})

	t.Run("SEC-035 an email for an unknown event cuts a huge payload", func(t *testing.T) {
		t.Parallel()

		msg := emailMessageForEvent([]string{"ops@example.com"}, "noreply@example.com", "del-1", "run.failed", payload)
		assert.Contains(t, msg.Text, "run-1")
		assert.LessOrEqual(t, len(msg.Text), maxNotificationPayloadBytes+128)
	})

	t.Run("SEC-035 the cut never splits a multibyte character", func(t *testing.T) {
		t.Parallel()

		text := boundedPayloadText([]byte(strings.Repeat("é", maxNotificationPayloadBytes)))
		assert.True(t, strings.HasSuffix(text, notificationTruncatedMarker))
		assert.NotContains(t, text, "�")
	})

	t.Run("SEC-035 a cost event email names only its fixed fields", func(t *testing.T) {
		t.Parallel()

		data, err := json.Marshal(map[string]any{
			"spike_ratio": 3.2, "today_spend": 100, "avg_7d_spend": 30, "top_contributor": "job-1", "org_id": "org-1",
			"api_key": "strait_CANARY-NOT-IN-EMAIL", "authorization": "Bearer CANARY-NOT-IN-EMAIL",
		})
		require.NoError(t, err)
		msg := emailMessageForEvent([]string{"ops@example.com"}, "noreply@example.com", "del-2", domain.NotificationEventCostAnomaly, data)
		assert.NotContains(t, msg.Text, "CANARY-NOT-IN-EMAIL")
		assert.NotContains(t, msg.Subject, "CANARY-NOT-IN-EMAIL")
	})

	t.Run("SEC-035 a webhook notification sends the payload signed and never the secret", func(t *testing.T) {
		t.Parallel()

		const secret = "whsec_CANARY-SIGNING-SECRET"
		var gotBody []byte
		var gotHeaders http.Header
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotBody, _ = io.ReadAll(r.Body)
			gotHeaders = r.Header.Clone()
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()
		cfg, err := json.Marshal(map[string]string{"url": srv.URL, "secret": secret})
		require.NoError(t, err)

		sender := NewWebhookSender(nil, WithAllowPrivateEndpoints(true))
		require.NoError(t, sender.Send(context.Background(), &domain.NotificationChannel{Config: cfg},
			&domain.NotificationDelivery{ID: "del-3", EventType: "run.failed", Payload: json.RawMessage(`{"run_id":"run-1"}`)}))

		assert.NotContains(t, string(gotBody), secret)
		for name, values := range gotHeaders {
			for _, v := range values {
				assert.NotContains(t, v, secret, "header %s must not carry the secret", name)
			}
		}
		assert.NotEmpty(t, gotHeaders.Get("X-Strait-Signature"), "the payload is signed with the secret instead")
	})
}
