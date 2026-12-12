package notification

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/httputil"
)

// A channel the API accepted is sent: Slack and Discord ask the same deployment
// guard as the registration and the webhook sender, not a strict one of their own.
func TestEVT284_ChatSendersAskTheDeploymentGuard(t *testing.T) {
	t.Parallel()

	for _, channel := range []string{domain.ChannelTypeSlack, domain.ChannelTypeDiscord} {
		for _, tc := range []struct {
			name, url string
			allow     bool
			sent      bool
		}{
			{name: "private address, allowed", url: "https://10.0.0.1/hook", allow: true, sent: true},
			{name: "private address, strict", url: "https://10.0.0.1/hook"},
			{name: "decimal address, allowed", url: "https://2130706433/hook", allow: true},
		} {
			t.Run("EVT-284 "+channel+" "+tc.name, func(t *testing.T) {
				t.Parallel()
				var requests int
				client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
					requests++
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
				})}
				worker := NewWorker(&stubNotificationStore{}, client, httputil.AllowPrivate(tc.allow))
				config, err := json.Marshal(map[string]string{"webhook_url": tc.url})
				require.NoError(t, err)

				err = worker.senders[channel].Send(context.Background(),
					&domain.NotificationChannel{Config: config},
					&domain.NotificationDelivery{EventType: "run.failed", Payload: json.RawMessage(`{}`)})

				if tc.sent {
					require.NoError(t, err)
					assert.Equal(t, 1, requests)
					return
				}
				require.Error(t, err)
				assert.Zero(t, requests)
			})
		}
	}
}
