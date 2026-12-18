package notification

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/telemetry"
	"strait/internal/testutil/telemetrytest"
)

type senderFunc func() error

func (f senderFunc) Send(context.Context, *domain.NotificationChannel, *domain.NotificationDelivery) error {
	return f()
}

// OBS-019 and OBS-043: a send has one span with its ids and how it ended. What the receiver or the configuration
// fails is expected.
//
//nolint:paralleltest // the recorder replaces the globals
func TestOBS019_ASendEndsExpected(t *testing.T) {
	for name, tc := range map[string]struct {
		channelType string
		enabled     bool
		send        error
		status      string
		code        string
	}{
		"delivered":       {channelType: "test", enabled: true, status: "delivered"},
		"send failed":     {channelType: "test", enabled: true, send: errors.New("hidden text"), status: "pending", code: "send_failed"},
		"channel is off":  {channelType: "test", status: statusFailed, code: "channel_disabled"},
		"no such channel": {channelType: "other", enabled: true, status: statusFailed, code: "channel_unsupported"},
	} {
		t.Run(name, func(t *testing.T) {
			rec := telemetrytest.Install(t)
			w := NewWorker(&channelStore{channel: domain.NotificationChannel{
				ID: "c", ProjectID: "p", ChannelType: tc.channelType, Enabled: tc.enabled,
			}}, nil, httputil.AllowPrivate(true))
			w.RegisterSender("test", senderFunc(func() error { return tc.send }))
			require.NoError(t, w.dispatch(t.Context(), &domain.NotificationDelivery{
				ID: "d", ChannelID: "c", ProjectID: "p", Payload: json.RawMessage(`{}`), MaxAttempts: 3,
			}))

			span := rec.Span(telemetry.SpanNotificationSend)
			for key, want := range map[string]string{
				telemetry.SpanKeyNotificationDeliveryID: "d", telemetry.SpanKeyChannelID: "c", telemetry.SpanKeyProjectID: "p", telemetry.SpanKeyStatus: tc.status,
			} {
				got, _ := telemetrytest.Attribute(span, key)
				assert.Equal(t, want, got.AsString(), key)
			}
			assert.Equal(t, tc.code, span.Status().Description)
			assert.Empty(t, span.Events())
			expected, failed := telemetrytest.Attribute(span, telemetry.SpanKeyErrorExpected)
			assert.Equal(t, tc.code != "", failed)
			assert.Equal(t, failed, expected.AsBool())
			if !failed {
				assert.Equal(t, codes.Unset, span.Status().Code)
			}
		})
	}
}
