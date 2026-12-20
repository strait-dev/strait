package notification

import (
	"encoding/json"
	"io"
	"net/http"
	"testing"

	"github.com/jarcoal/httpmock"
	"github.com/leonardomso/tick/guard"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/publicid/publicidtest"
)

// notificationPayloads is the body of each notification, as its writer saves it.
func notificationPayloads() map[string]json.RawMessage {
	id := domain.NewIDString
	return map[string]json.RawMessage{
		domain.NotificationEventApprovalRequested: json.RawMessage(`{"approval_id":"` + id() + `","run_id":"` + id() + `","action_id":"` + id() + `","step_run_id":"` + id() + `"}`),
		domain.NotificationEventBudgetThreshold:   json.RawMessage(`{"project_id":"` + id() + `","threshold_pct":80}`),
		domain.NotificationEventCostAnomaly:       json.RawMessage(`{"project_id":"` + id() + `","severity":"high"}`),
		domain.NotificationEventJobAnomaly:        json.RawMessage(`{"project_id":"` + id() + `","job_id":"` + id() + `"}`),
		"run.failed":                              json.RawMessage(`{"project_id":"` + id() + `","job_id":"` + id() + `","run_id":"` + id() + `"}`),
	}
}

// REST-029: no channel sends a bare UUID, in a header, in a field or inside a text.
func TestSenders_REST029_NoMessageCarriesABareUUID(t *testing.T) {
	t.Parallel()
	const url = "https://example.com/hook"
	type sent struct {
		header http.Header
		body   []byte
	}
	for eventType, payload := range notificationPayloads() {
		for name, build := range map[string]func(client *http.Client) (ChannelSender, *domain.NotificationChannel){
			"webhook": func(client *http.Client) (ChannelSender, *domain.NotificationChannel) {
				return NewWebhookSender(client), newTestChannel(url, "a-secret")
			},
			"slack": func(client *http.Client) (ChannelSender, *domain.NotificationChannel) {
				return NewSlackSender(client, httputil.Strict()), &domain.NotificationChannel{Config: json.RawMessage(`{"webhook_url":"` + url + `"}`)}
			},
			"discord": func(client *http.Client) (ChannelSender, *domain.NotificationChannel) {
				return NewDiscordSender(client, httputil.Strict()), &domain.NotificationChannel{Config: json.RawMessage(`{"webhook_url":"` + url + `"}`)}
			},
			"pagerduty": func(client *http.Client) (ChannelSender, *domain.NotificationChannel) {
				return NewPagerDutySender(client, httputil.Strict(), guard.RetryPolicy{}), pagerDutyChannel()
			},
		} {
			t.Run(name+" "+eventType, func(t *testing.T) {
				t.Parallel()
				client, transport := newMockClient(t)
				var got sent
				transport.RegisterNoResponder(func(req *http.Request) (*http.Response, error) {
					body, err := io.ReadAll(req.Body)
					got = sent{header: req.Header.Clone(), body: body}
					return httpmock.NewStringResponse(http.StatusOK, ""), err
				})
				sender, channel := build(client)
				delivery := newTestDelivery(eventType, payload)
				delivery.ID = domain.NewIDString()
				require.NoError(t, sender.Send(t.Context(), channel, delivery))

				require.NotEmpty(t, got.body)
				assert.Empty(t, publicidtest.BareHeaders(got.header), "headers %v", got.header)
				assert.Empty(t, publicidtest.Bare(got.body), "body %s", got.body)
			})
		}

		t.Run("email "+eventType, func(t *testing.T) {
			t.Parallel()
			mock := &mockNotificationEmailClient{}
			delivery := newTestDelivery(eventType, payload)
			delivery.ID = domain.NewIDString()
			require.NoError(t, NewEmailSenderWithClient(mock, "alerts@example.com").
				Send(t.Context(), &domain.NotificationChannel{Config: json.RawMessage(`{"to":"a@example.com"}`)}, delivery))
			require.Len(t, mock.calls, 1)
			message := mock.calls[0]
			assert.Empty(t, publicidtest.Bare([]byte(message.Subject+"\n"+message.Text)), "email %s", message.Text)
		})
	}
}
