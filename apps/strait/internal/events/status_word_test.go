package events

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// REST-581: `status` says where a thing is in its life in everything the relay sends. `state` is the word of the
// database, and of what a customer's code saved.
func TestRelay_REST581_NoMessageSaysState(t *testing.T) {
	t.Parallel()
	for name := range everyNewsEvent(t, newRelayMemory(), domain.NewIDString()) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			project := domain.NewIDString()
			memory := newRelayMemory()
			memory.events = []store.OutboxEvent{everyNewsEvent(t, memory, project)[name]}
			memory.subscriptions = []domain.WebhookSubscription{relaySubscription(project, "https://example.com", "*", domain.WebhookEventCleanupFailed)}
			memory.channels = []domain.NotificationChannel{relayChannel(project)}
			relay, sinks := newTestRelay(t, memory)
			require.NoError(t, relay.Drain(t.Context()))

			messages := make([][]byte, 0, len(memory.webhooks)+len(memory.notifications)+len(sinks.messages)+len(sinks.statuses))
			for _, delivery := range memory.webhooks {
				messages = append(messages, delivery.Payload)
			}
			for _, delivery := range memory.notifications {
				messages = append(messages, delivery.Payload)
			}
			for _, message := range append(sinks.messages, sinks.statuses...) {
				messages = append(messages, message.Data)
			}
			require.NotEmpty(t, messages)
			for _, message := range messages {
				var fields map[string]any
				require.NoError(t, json.Unmarshal(message, &fields))
				assertNoState(t, fields, string(message))
			}
		})
	}
}

func assertNoState(t *testing.T, fields map[string]any, message string) {
	t.Helper()
	for _, word := range []string{"state", "from_state", "undo_state"} {
		assert.NotContains(t, fields, word, message)
	}
	if topic, ok := fields["topic"].(string); ok {
		assert.NotContains(t, topic, "state", message)
	}
	if record, ok := fields["record"].(map[string]any); ok {
		assertNoState(t, record, message)
	}
}
