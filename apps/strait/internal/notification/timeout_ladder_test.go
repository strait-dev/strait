package notification

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/failsafe-go/failsafe-go/retrypolicy"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/httputil"
)

type evtTimeoutError struct{}

func (evtTimeoutError) Error() string   { return "i/o timeout" }
func (evtTimeoutError) Timeout() bool   { return true }
func (evtTimeoutError) Temporary() bool { return true }

var _ net.Error = evtTimeoutError{}

func evtTimeoutWorker(t *testing.T, channelType, config string, sender ChannelSender, saved *[]domain.NotificationDelivery) *Worker {
	t.Helper()
	st := &controllableNotificationStore{
		getChanFn: func(_ context.Context, _, _ string) (*domain.NotificationChannel, error) {
			return &domain.NotificationChannel{
				ID: "ch-1", ProjectID: "proj-1", ChannelType: channelType, Config: json.RawMessage(config), Enabled: true,
			}, nil
		},
		updateFn: func(_ context.Context, d *domain.NotificationDelivery) (bool, error) {
			*saved = append(*saved, *d)
			return true, nil
		},
	}
	w := NewWorker(st, &http.Client{}, httputil.Strict())
	w.RegisterSender(channelType, sender)
	return w
}

func TestEVT242_TimeoutIsRetriedOnTheThirtyOneTwentyFourEightyLadder(t *testing.T) {
	t.Parallel()

	timeoutSender := ChannelSenderFunc(func(context.Context, *domain.NotificationChannel, *domain.NotificationDelivery) error {
		return &url.Error{Op: "Post", URL: "https://hooks.slack.com/services/T00/B00/secret-token", Err: evtTimeoutError{}}
	})

	for _, tc := range []struct {
		channelType string
		config      string
	}{
		{domain.ChannelTypeSlack, `{"webhook_url":"https://hooks.slack.com/services/T00/B00/secret-token"}`},
		{domain.ChannelTypeDiscord, `{"webhook_url":"https://discord.com/api/webhooks/1/secret-token"}`},
		{domain.ChannelTypeWebhook, `{"url":"https://example.com/hook","secret":"signing-secret-xyz"}`},
	} {
		t.Run("EVT-242 "+tc.channelType+" timeouts climb the ladder and then fail", func(t *testing.T) {
			t.Parallel()
			var saved []domain.NotificationDelivery
			w := evtTimeoutWorker(t, tc.channelType, tc.config, timeoutSender, &saved)

			want := []time.Duration{30 * time.Second, 120 * time.Second, 480 * time.Second}
			d := domain.NotificationDelivery{ID: "del-1", ChannelID: "ch-1", ProjectID: "proj-1", EventType: "run.failed", Payload: json.RawMessage(`{}`), Status: "pending", MaxAttempts: 4}

			for i, backoff := range want {
				before := time.Now()
				require.NoError(t, w.dispatch(context.Background(), &d))
				require.Len(t, saved, i+1)
				got := saved[i]
				assert.Equal(t, "pending", got.Status, "attempt %d is retried", i+1)
				assert.Equal(t, i+1, got.Attempts)
				require.NotNil(t, got.NextRetryAt)
				assert.WithinDuration(t, before.Add(backoff), *got.NextRetryAt, 2*time.Second, "attempt %d waits %s", i+1, backoff)
				assert.NotContains(t, got.LastError, "secret-token", "the endpoint secret is not kept in last_error")
				assert.NotContains(t, got.LastError, "signing-secret-xyz")
				d = got
			}

			require.NoError(t, w.dispatch(context.Background(), &d))
			last := saved[len(saved)-1]
			assert.Equal(t, "failed", last.Status, "the last attempt ends the retries")
			assert.Equal(t, 4, last.Attempts)
			assert.Nil(t, last.NextRetryAt)
		})
	}

	t.Run("EVT-242 a real client timeout against a slow receiver is retried, not failed", func(t *testing.T) {
		t.Parallel()
		release := make(chan struct{})
		slow := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
			<-release
		}))
		t.Cleanup(slow.Close)
		t.Cleanup(func() { close(release) })

		var saved []domain.NotificationDelivery
		st := &controllableNotificationStore{
			getChanFn: func(_ context.Context, _, _ string) (*domain.NotificationChannel, error) {
				cfg, _ := json.Marshal(webhookConfig{URL: slow.URL})
				return &domain.NotificationChannel{ID: "ch-1", ProjectID: "proj-1", ChannelType: domain.ChannelTypeWebhook, Config: cfg, Enabled: true}, nil
			},
			updateFn: func(_ context.Context, d *domain.NotificationDelivery) (bool, error) {
				saved = append(saved, *d)
				return true, nil
			},
		}
		w := NewWorker(st, &http.Client{Timeout: 100 * time.Millisecond}, httputil.AllowPrivate(true), WithWebhookRetryPolicy(retrypolicy.NewBuilder[*http.Response]().WithMaxRetries(0).Build())) //nolint:bodyclose // failsafe's generic policy builder holds no response
		d := domain.NotificationDelivery{ID: "del-1", ChannelID: "ch-1", ProjectID: "proj-1", EventType: "run.failed", Payload: json.RawMessage(`{}`), Status: "pending", MaxAttempts: 3}

		before := time.Now()
		require.NoError(t, w.dispatch(context.Background(), &d))

		require.Len(t, saved, 1)
		assert.Equal(t, "pending", saved[0].Status)
		require.NotNil(t, saved[0].NextRetryAt)
		assert.WithinDuration(t, before.Add(30*time.Second), *saved[0].NextRetryAt, 3*time.Second)
		assert.NotEmpty(t, saved[0].LastError)
	})
}
