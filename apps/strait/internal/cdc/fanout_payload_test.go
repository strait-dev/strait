package cdc

import (
	"context"
	"encoding/json"
	"sort"
	"testing"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// trigRunRowWithCustomerData is a job_runs change record as the CDC feed
// delivers it: the identifying columns plus the customer's input, output and
// metadata, which a fan-out payload must never carry.
func trigRunRowWithCustomerData(status string) Message {
	record, _ := json.Marshal(map[string]any{
		"id":         "run-42",
		"job_id":     "job-7",
		"project_id": "p1",
		"status":     status,
		"attempt":    2,
		"error":      "boom",
		"payload":    map[string]any{"customer_email": "pii@example.com", "api_token": "tok_live_input"},
		"result":     map[string]any{"card": "4242424242424242"},
		"metadata":   map[string]any{"secret": "meta-secret-value"},
		"api_secret": "sealed:abc123",
	})
	return Message{Action: ActionUpdate, Record: record, Metadata: Metadata{TableName: "job_runs"}}
}

func trigPayloadKeys(t *testing.T, payload json.RawMessage) []string {
	t.Helper()
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(payload, &decoded))
	keys := make([]string, 0, len(decoded))
	for k := range decoded {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

var trigAllowedTerminalKeys = []string{"attempt", "error", "event_type", "job_id", "project_id", "run_id", "status", "timestamp"}

func TestEVT182_FanOutPayloadCarriesRunDataOnly(t *testing.T) {
	t.Parallel()

	terminal := map[string]string{
		"completed": "run.completed",
		"failed":    "run.failed",
		"timed_out": "run.timed_out",
		"canceled":  "run.canceled",
	}
	for status, eventType := range terminal {
		t.Run("EVT-182 notification payload for "+status+" has run id, status and job, and no run input or secret", func(t *testing.T) {
			t.Parallel()
			store := &mockNotificationStore{channels: []domain.NotificationChannel{{ID: "ch-1", ProjectID: "p1", ChannelType: "slack", Enabled: true}}}
			require.NoError(t, NewNotificationTriggerHandler(store, nil).Handle(context.Background(), trigRunRowWithCustomerData(status)))
			require.Len(t, store.deliveries, 1)

			payload := store.deliveries[0].Payload
			assert.Equal(t, trigAllowedTerminalKeys, trigPayloadKeys(t, payload))
			var decoded map[string]any
			require.NoError(t, json.Unmarshal(payload, &decoded))
			assert.Equal(t, "run-42", decoded["run_id"])
			assert.Equal(t, "job-7", decoded["job_id"])
			assert.Equal(t, status, decoded["status"])
			assert.Equal(t, eventType, decoded["event_type"])
			assert.Equal(t, "p1", decoded["project_id"])
			for _, leaked := range []string{"pii@example.com", "tok_live_input", "4242424242424242", "meta-secret-value", "sealed:abc123"} {
				assert.NotContains(t, string(payload), leaked)
			}
		})

		t.Run("EVT-182 webhook payload for "+status+" has run id, status and job, and no run input or secret", func(t *testing.T) {
			t.Parallel()
			store := &mockWebhookStore{subs: []domain.WebhookSubscription{
				{ID: "sub-1", ProjectID: "p1", WebhookURL: "https://example.com/hook", EventTypes: []string{eventType}, Secret: "whsec", Active: true},
			}}
			require.NoError(t, NewWebhookTriggerHandler(store, nil).Handle(context.Background(), trigRunRowWithCustomerData(status)))
			require.Len(t, store.deliveries, 1)

			payload := store.deliveries[0].Payload
			assert.Equal(t, trigAllowedTerminalKeys, trigPayloadKeys(t, payload))
			for _, leaked := range []string{"pii@example.com", "tok_live_input", "4242424242424242", "meta-secret-value", "sealed:abc123", "whsec"} {
				assert.NotContains(t, string(payload), leaked)
			}
		})
	}

	t.Run("EVT-182 a non-terminal run change produces no payload", func(t *testing.T) {
		t.Parallel()
		store := &mockNotificationStore{channels: []domain.NotificationChannel{{ID: "ch-1", ProjectID: "p1", ChannelType: "slack", Enabled: true}}}
		require.NoError(t, NewNotificationTriggerHandler(store, nil).Handle(context.Background(), trigRunRowWithCustomerData("executing")))
		assert.Empty(t, store.deliveries)
	})
}
