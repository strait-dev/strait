package notification

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// ALLOW_PRIVATE_ENDPOINTS opens private addresses to a notification webhook, not
// every text the strict guard cannot read as an address.
func TestWebhookSenderAsksTheGuardOfItsDeployment(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, url string
		allow     bool
		sent      bool
	}{
		{name: "private address, allowed", url: "http://10.0.0.1/hook", allow: true, sent: true},
		{name: "loopback, allowed", url: "http://127.0.0.1/hook", allow: true, sent: true},
		{name: "private address, strict", url: "http://10.0.0.1/hook"},
		{name: "decimal address, allowed", url: "http://2130706433/hook", allow: true},
		{name: "octal address, allowed", url: "http://0177.0.0.1/hook", allow: true},
	} {
		t.Run("REST-230 "+tc.name, func(t *testing.T) {
			t.Parallel()
			var requests int
			client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				requests++
				return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
			})}
			sender := NewWebhookSender(client, WithWebhookAllowPrivateEndpoints(tc.allow))
			config, err := json.Marshal(webhookConfig{URL: tc.url})
			require.NoError(t, err)

			err = sender.Send(context.Background(), &domain.NotificationChannel{Config: config}, &domain.NotificationDelivery{})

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
