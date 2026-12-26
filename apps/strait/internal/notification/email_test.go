package notification

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

type mockNotificationEmailClient struct {
	sendFn func(ctx context.Context, msg EmailMessage) error
	calls  []EmailMessage
}

func (m *mockNotificationEmailClient) Send(ctx context.Context, msg EmailMessage) error {
	m.calls = append(m.calls, msg)
	if m.sendFn != nil {
		return m.sendFn(ctx, msg)
	}
	return nil
}

func TestEmailSender_SendSuccess(t *testing.T) {
	t.Parallel()

	mock := &mockNotificationEmailClient{}
	sender := NewEmailSenderWithClient(mock, "alerts@strait.dev")

	channel := &domain.NotificationChannel{
		ID:        "ch-1",
		ProjectID: "proj-1",
		Config:    json.RawMessage(`{"to":"user@example.com"}`),
	}
	delivery := &domain.NotificationDelivery{
		ID:        "d-1",
		EventType: domain.NotificationEventBudgetThreshold,
		Payload:   json.RawMessage(`{"project_id":"proj-1","daily_cost_microusd":85000}`),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, channel, delivery)
	require.NoError(t, err)
	require.Len(t, mock.calls, 1)

	req := mock.calls[0]
	assert.Equal(t, []string{"user@example.com"}, req.To)
	assert.Equal(t, "alerts@strait.dev", req.From)
	assert.Contains(t, req.Subject, "Budget threshold reached")
	assert.Equal(t, "notification:d-1:budget.threshold_reached", req.IdempotencyKey)
}

func TestEmailSender_SendFailure_ReturnsError(t *testing.T) {
	t.Parallel()

	mock := &mockNotificationEmailClient{
		sendFn: func(_ context.Context, _ EmailMessage) error {
			return errors.New("app email API error")
		},
	}
	sender := NewEmailSenderWithClient(mock, "alerts@strait.dev")

	channel := &domain.NotificationChannel{Config: json.RawMessage(`{"to":"user@example.com"}`)}
	delivery := &domain.NotificationDelivery{
		EventType: domain.NotificationEventBudgetThreshold,
		Payload:   json.RawMessage(`{}`),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, channel, delivery)
	require.Error(t, err)
	require.ErrorContains(t, err, "send notification email")
}

func TestEmailSender_EVT157_MissingClient_Fails(t *testing.T) {
	t.Parallel()

	_, err := NewEmailSender(nil, "noreply@strait.dev")
	require.Error(t, err)
}

func TestEmailSender_EVT156_MapsEventPayloadsToMessages(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		eventType   string
		payload     map[string]any
		wantSubject string
		wantText    []string
	}{
		{
			name:      "anomaly_spike",
			eventType: domain.NotificationEventCostAnomaly,
			payload: map[string]any{
				"org_id":          "org-1",
				"spike_ratio":     5.0,
				"severity":        "high",
				"today_spend":     5000.0,
				"avg_7d_spend":    1000.0,
				"top_contributor": "proj-main",
			},
			wantSubject: "Cost anomaly detected (high)",
			wantText:    []string{"5.0x", "5000 micro-USD", "1000 micro-USD", "proj-main", "org-1"},
		},
		{
			name:      "budget_threshold",
			eventType: domain.NotificationEventBudgetThreshold,
			payload: map[string]any{
				"project_id":          "proj-1",
				"threshold_pct":       90.0,
				"daily_cost_microusd": 85000.0,
				"limit_microusd":      100000.0,
			},
			wantSubject: "Budget threshold reached (90%)",
			wantText:    []string{"proj-1", "90%", "85000 micro-USD", "100000 micro-USD"},
		},
		{
			name:      "INS-085 job failure rate",
			eventType: domain.NotificationEventJobAnomaly,
			payload: map[string]any{
				"project_id": "proj-1", "job_id": "job-1", "metric": "failure_rate", "value": 0.5, "average": 0.1, "limit": 0.2, "runs": 40.0,
			},
			wantSubject: "Job anomaly detected (failure rate)",
			wantText:    []string{"proj-1", "job-1", "0.50 over 40 runs", "0.10", "0.20"},
		},
		{
			name:      "INS-085 job duration",
			eventType: domain.NotificationEventJobAnomaly,
			payload: map[string]any{
				"project_id": "proj-1", "job_id": "job-1", "metric": "p95_duration_secs", "value": 30.0, "average": 10.0, "limit": 15.0, "runs": 40.0,
			},
			wantSubject: "Job anomaly detected (p95 duration)",
			wantText:    []string{"30.00 seconds over 40 runs", "10.00 seconds", "15.00 seconds"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mock := &mockNotificationEmailClient{}
			sender := NewEmailSenderWithClient(mock, "noreply@strait.dev")

			payloadBytes, _ := json.Marshal(tt.payload)
			channel := &domain.NotificationChannel{Config: json.RawMessage(`{"to":"user@example.com"}`)}
			delivery := &domain.NotificationDelivery{
				ID:        "delivery-1",
				EventType: tt.eventType,
				Payload:   payloadBytes,
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			require.NoError(t, sender.Send(ctx, channel, delivery))
			require.Len(t, mock.calls, 1)

			msg := mock.calls[0]
			assert.Equal(t, tt.wantSubject, msg.Subject)
			for _, want := range tt.wantText {
				assert.Contains(t, msg.Text, want)
			}
		})
	}
}

func TestEmailSender_EVT156_UnknownEventFallsBackToGenericMessage(t *testing.T) {
	t.Parallel()

	mock := &mockNotificationEmailClient{}
	sender := NewEmailSenderWithClient(mock, "noreply@example.com")

	channel := &domain.NotificationChannel{Config: json.RawMessage(`{"to":"user@example.com"}`)}
	delivery := &domain.NotificationDelivery{
		ID:        "d-unknown",
		EventType: "unknown.event",
		Payload:   json.RawMessage(`{"field":"value"}`),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, sender.Send(ctx, channel, delivery))
	require.Len(t, mock.calls, 1)
	assert.Equal(t, "noreply@example.com", mock.calls[0].From)
	assert.Equal(t, "Strait notification: unknown.event", mock.calls[0].Subject)
	assert.Contains(t, mock.calls[0].Text, "unknown.event")
	assert.Contains(t, mock.calls[0].Text, `{"field":"value"}`)
}

func TestEmailSender_EVT157_EmptyRecipient_Fails(t *testing.T) {
	t.Parallel()

	mock := &mockNotificationEmailClient{}
	sender := NewEmailSenderWithClient(mock, "noreply@strait.dev")

	channel := &domain.NotificationChannel{Config: json.RawMessage(`{"to":""}`)}
	delivery := &domain.NotificationDelivery{
		EventType: domain.NotificationEventBudgetThreshold,
		Payload:   json.RawMessage(`{}`),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, channel, delivery)
	require.Error(t, err)
}

func TestEmailSender_EVT157_InvalidConfig_Fails(t *testing.T) {
	t.Parallel()

	mock := &mockNotificationEmailClient{}
	sender := NewEmailSenderWithClient(mock, "noreply@strait.dev")

	channel := &domain.NotificationChannel{Config: json.RawMessage(`not-json`)}
	delivery := &domain.NotificationDelivery{
		EventType: domain.NotificationEventBudgetThreshold,
		Payload:   json.RawMessage(`{}`),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, channel, delivery)
	require.Error(t, err)
}

// There is no default sender: an empty from address fails the delivery with
// the variable to set instead of sending as a domain the operator does not own.
func TestEmailSender_EmptyFromAddress_FailsWithoutSending(t *testing.T) {
	t.Parallel()

	for _, from := range []string{"", "   "} {
		mock := &mockNotificationEmailClient{}
		sender := NewEmailSenderWithClient(mock, from)

		channel := &domain.NotificationChannel{Config: json.RawMessage(`{"to":"user@example.com"}`)}
		delivery := &domain.NotificationDelivery{
			EventType: domain.NotificationEventBudgetThreshold,
			Payload:   json.RawMessage(`{}`),
		}

		err := sender.Send(context.Background(), channel, delivery)
		require.ErrorContains(t, err, "RESEND_FROM_EMAIL")
		assert.Empty(t, mock.calls)
	}
}
