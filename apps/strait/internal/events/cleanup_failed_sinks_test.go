package events

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestRelayCleanupFailed(t *testing.T) {
	t.Parallel()
	project, other := testutil.ID("relay-cleanup-project"), testutil.ID("relay-cleanup-other")
	run, parent := testutil.ID("relay-cleanup-run"), testutil.ID("relay-cleanup-parent")
	payload := map[string]any{
		"run_id": run, "parent_run_id": parent, "project_id": project, "workflow_id": testutil.ID("relay-cleanup-wf"),
		"version_id": testutil.ID("relay-cleanup-version"), "state": "failed", "failure_reason": "non_retryable",
	}
	failed := func(t *testing.T, projectID string, payload map[string]any) store.OutboxEvent {
		t.Helper()
		return relayCapturedEvent(t, 1, projectID, store.TopicCleanupFailed, "run", run, payload)
	}
	subscribe := func(memory *relayMemory, projectID, url string, types ...string) {
		sub := relaySubscription(projectID, "https://example.com/"+url, types...)
		sub.ID = testutil.ID("relay-cleanup-sub-" + url)
		memory.subscriptions = append(memory.subscriptions, sub)
	}

	t.Run("WFL-149 a failed cleanup reaches the subscriptions that ask for it and the project's channels", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		subscribe(memory, project, "cleanup", domain.WebhookEventCleanupFailed)
		subscribe(memory, project, "all", "*")
		subscribe(memory, project, "runs", domain.WebhookEventRunFailed)
		subscribe(memory, other, "other", "*")
		memory.channels = []domain.NotificationChannel{relayChannel(project), relayChannel(other)}
		memory.events = []store.OutboxEvent{failed(t, project, payload)}
		relay, _ := newTestRelay(t, memory)
		require.NoError(t, relay.Drain(context.Background()))

		want := map[string]any{
			"type": domain.WebhookEventCleanupFailed, "project_id": project, "run_id": run, "parent_run_id": parent,
			"workflow_id": payload["workflow_id"], "version_id": payload["version_id"], "status": "failed",
			"failure_reason": "non_retryable", "timestamp": "2026-03-04T05:06:07Z",
			"event_id": domain.PublicEventID(memory.events[0].ID), "seq": float64(1), "version": float64(1),
		}
		require.Len(t, memory.webhooks, 2)
		assert.ElementsMatch(t, []string{testutil.ID("relay-cleanup-sub-cleanup"), testutil.ID("relay-cleanup-sub-all")},
			[]string{memory.webhooks[0].SubscriptionID, memory.webhooks[1].SubscriptionID})
		for _, delivery := range memory.webhooks {
			var body map[string]any
			require.NoError(t, json.Unmarshal(delivery.Payload, &body))
			assert.Equal(t, want, body)
		}
		require.Len(t, memory.notifications, 1)
		assert.Equal(t, relayChannel(project).ID, memory.notifications[0].ChannelID)
		assert.Equal(t, domain.WebhookEventCleanupFailed, memory.notifications[0].EventType)
		var body map[string]any
		require.NoError(t, json.Unmarshal(memory.notifications[0].Payload, &body))
		assert.Equal(t, want, body)
	})

	t.Run("WFL-149 an event with no run, or of no project, is told to nobody", func(t *testing.T) {
		t.Parallel()
		for name, event := range map[string]store.OutboxEvent{
			"no run":     failed(t, project, map[string]any{"state": "failed"}),
			"no project": failed(t, nilUUID, payload),
		} {
			memory := newRelayMemory()
			subscribe(memory, project, "all", "*")
			memory.channels = []domain.NotificationChannel{relayChannel(project)}
			memory.events = []store.OutboxEvent{event}
			relay, _ := newTestRelay(t, memory)
			require.NoError(t, relay.Drain(context.Background()), name)
			assert.Empty(t, memory.webhooks, name)
			assert.Empty(t, memory.notifications, name)
		}
	})

	t.Run("WFL-149 a subscription may name the event", func(t *testing.T) {
		t.Parallel()
		assert.Contains(t, domain.SubscribableWebhookEventTypes(), domain.WebhookEventCleanupFailed)
	})
}
