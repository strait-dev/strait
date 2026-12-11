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

//nolint:paralleltest,tparallel // swaps process state through httputil.SetLookupHostForTest
func TestSEC092_NotificationSendersNeverReachMetadata(t *testing.T) {
	t.Cleanup(httputil.SetLookupHostForTest(func(string) ([]string, error) { return []string{"169.254.169.254"}, nil }))

	for channel, field := range map[string]string{
		domain.ChannelTypeWebhook: "url",
		domain.ChannelTypeSlack:   "webhook_url",
		domain.ChannelTypeDiscord: "webhook_url",
	} {
		for what, target := range map[string]string{
			"a metadata address":          "https://169.254.169.254/latest/meta-data/",
			"a name resolving to one":     "https://imds.corp.example/hook",
			"the ECS credentials address": "https://169.254.170.2/v2/credentials",
		} {
			t.Run("SEC-092 "+channel+" refuses "+what+" with private endpoints allowed", func(t *testing.T) {
				var requests int
				client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
					requests++
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
				})}
				worker := NewWorker(&stubNotificationStore{}, client, httputil.AllowPrivate(true))
				config, err := json.Marshal(map[string]string{field: target})
				require.NoError(t, err)

				err = worker.senders[channel].Send(context.Background(),
					&domain.NotificationChannel{Config: config},
					&domain.NotificationDelivery{EventType: "run.failed", Payload: json.RawMessage(`{}`)})

				require.ErrorContains(t, err, "metadata or link-local")
				assert.Zero(t, requests)
			})
		}
	}
}
