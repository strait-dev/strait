package notification

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/testutil/telemetrytest"
)

// channelStore serves one channel of any type.
type channelStore struct {
	stubNotificationStore

	channel domain.NotificationChannel
}

func (s *channelStore) GetNotificationChannel(context.Context, string, string) (*domain.NotificationChannel, error) {
	return &s.channel, nil
}

func (s *channelStore) UpdateClaimedNotificationDelivery(context.Context, *domain.NotificationDelivery) (bool, error) {
	return true, nil
}

// OBS-012: every sender puts the span of the send, in the trace of the run it announces, in its request.
//
//nolint:paralleltest // the recorder replaces the globals
func TestOBS012_EveryNotificationIsInTheTraceOfItsRun(t *testing.T) {
	const trace = "4bf92f3577b34da6a3ce929d0e0e4736"
	var parent string
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parent = r.Header.Get("Traceparent")
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()
	email, err := NewResendClient("key", WithResendBaseURL(receiver.URL), WithResendHTTPClient(receiver.Client()))
	require.NoError(t, err)

	for channelType, config := range map[string]string{
		domain.ChannelTypeWebhook: `{"url":"` + receiver.URL + `"}`,
		domain.ChannelTypeSlack:   `{"webhook_url":"` + receiver.URL + `"}`,
		domain.ChannelTypeDiscord: `{"webhook_url":"` + receiver.URL + `"}`,
		domain.ChannelTypeEmail:   `{"to":"a@example.com"}`,
	} {
		t.Run(channelType, func(t *testing.T) {
			rec := telemetrytest.Install(t)
			parent = ""
			channel := domain.NotificationChannel{ID: "c", ProjectID: "p", ChannelType: channelType, Enabled: true, Config: json.RawMessage(config)}
			w := NewWorkerWithEmail(&channelStore{channel: channel}, receiver.Client(), httputil.AllowPrivate(true), email, "strait@example.com")
			delivery := &domain.NotificationDelivery{
				ID: "d", ChannelID: "c", ProjectID: "p", EventType: "run.failed", Payload: json.RawMessage(`{"run_id":"r"}`),
				MaxAttempts: 1, Traceparent: "00-" + trace + "-00f067aa0ba902b7-01",
			}
			require.NoError(t, w.dispatch(t.Context(), delivery))
			require.Empty(t, delivery.LastError)
			assert.Equal(t, trace, domain.TraceID(parent))
			assert.Equal(t, rec.Span("notification.Send").SpanContext().SpanID().String(), parent[36:52])
		})
	}
}
