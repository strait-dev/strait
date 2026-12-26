package notification

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"testing"

	"github.com/leonardomso/tick/guard"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/httputil"
)

// A channel's webhook URL token and signing secret must not reach last_error or
// the logs, for every sender and every way a send can fail.
//
//nolint:paralleltest // replaces the process default logger
func TestEVT248_ChannelSinkKeepsSecretsOutOfLastErrorAndLogs(t *testing.T) {
	// Not parallel: the test swaps the default logger.
	const (
		token   = "url-token-5e21c8"
		signing = "signing-secret-9d03b7"
		routing = "R0UT1NGKEYCANARY0123456789ABCDEF"
	)

	channels := []struct {
		channelType string
		config      string
		url         string
	}{
		{domain.ChannelTypeSlack, `{"webhook_url":"https://hooks.slack.com/services/T00/B00/` + token + `"}`, "https://hooks.slack.com/services/T00/B00/" + token},
		{domain.ChannelTypeDiscord, `{"webhook_url":"https://discord.com/api/webhooks/1/` + token + `"}`, "https://discord.com/api/webhooks/1/" + token},
		{domain.ChannelTypeWebhook, `{"url":"https://example.com/hook?token=` + token + `","secret":"` + signing + `"}`, "https://example.com/hook?token=" + token},
		{domain.ChannelTypePagerDuty, `{"routing_key":"` + routing + `"}`, pagerDutyEventsURL},
	}

	faults := []struct {
		name string
		rt   roundTripFunc
	}{
		{name: "transport error", rt: func(r *http.Request) (*http.Response, error) {
			return nil, &url.Error{Op: "Post", URL: r.URL.String(), Err: errors.New("dial tcp 10.0.0.1:443: connect: connection refused")}
		}},
		{name: "timeout", rt: func(r *http.Request) (*http.Response, error) {
			return nil, &url.Error{Op: "Post", URL: r.URL.String(), Err: evtTimeoutError{}}
		}},
		{name: "5xx", rt: func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusInternalServerError, Body: http.NoBody, Header: http.Header{}}, nil
		}},
		{name: "4xx", rt: func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusBadRequest, Body: http.NoBody, Header: http.Header{}}, nil
		}},
	}

	for _, ch := range channels {
		for _, fault := range faults {
			t.Run("EVT-248 "+ch.channelType+" "+fault.name, func(t *testing.T) {
				var logBuf bytes.Buffer
				previous := slog.Default()
				slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
				t.Cleanup(func() { slog.SetDefault(previous) })

				var saved []domain.NotificationDelivery
				st := &controllableNotificationStore{
					getChanFn: func(context.Context, string, string) (*domain.NotificationChannel, error) {
						return &domain.NotificationChannel{ID: "ch-1", ProjectID: "proj-1", ChannelType: ch.channelType, Config: json.RawMessage(ch.config), Enabled: true}, nil
					},
					updateFn: func(_ context.Context, d *domain.NotificationDelivery) (bool, error) {
						saved = append(saved, *d)
						return true, nil
					},
				}
				w := NewWorker(st, &http.Client{Transport: fault.rt}, httputil.AllowPrivate(true), WithWebhookRetryPolicy(guard.RetryPolicy{Attempts: 1}))
				d := domain.NotificationDelivery{ID: "del-1", ChannelID: "ch-1", ProjectID: "proj-1", EventType: "run.failed", Payload: json.RawMessage(`{}`), Status: "pending", MaxAttempts: 3}

				require.NoError(t, w.dispatch(context.Background(), &d))

				require.Len(t, saved, 1)
				assert.NotEmpty(t, saved[0].LastError)
				for _, secret := range []string{token, signing, routing, ch.url} {
					assert.NotContains(t, saved[0].LastError, secret, "last_error")
					assert.NotContains(t, logBuf.String(), secret, "log output")
				}
			})
		}
	}
}
