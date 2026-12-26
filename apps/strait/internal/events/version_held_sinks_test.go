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

func TestRelayWorkflowRunVersionHeld(t *testing.T) {
	t.Parallel()
	project, run := testutil.ID("relay-held-project"), testutil.ID("relay-held-run")
	held := func(t *testing.T, projectID string, payload map[string]any) store.OutboxEvent {
		t.Helper()
		return relayCapturedEvent(t, 1, projectID, store.TopicWorkflowRunVersionHeld, "run", run, payload)
	}
	payload := map[string]any{
		"run_id": run, "workflow_id": testutil.ID("relay-held-wf"), "project_id": project,
		"version_id": testutil.ID("relay-held-version"), "code_version": "build-41",
	}
	subscribe := func(memory *relayMemory, projectID, url string, types ...string) {
		sub := relaySubscription(projectID, "https://example.com/"+url, types...)
		sub.ID = testutil.ID("relay-held-sub-" + url)
		memory.subscriptions = append(memory.subscriptions, sub)
	}
	want := func(event store.OutboxEvent) map[string]any {
		return map[string]any{
			"type": domain.WebhookEventWorkflowRunVersionHeld, "project_id": project, "run_id": run,
			"workflow_id": payload["workflow_id"], "version_id": payload["version_id"], "code_version": "build-41",
			"kind": "workflow", "status": "paused",
			"target":    map[string]any{"id": payload["workflow_id"], "kind": "workflow", "version_id": payload["version_id"]},
			"timestamp": "2026-03-04T05:06:07Z", "event_id": domain.PublicEventID(event.ID), "seq": float64(1), "version": float64(1),
		}
	}

	t.Run("WFL-242 a held run reaches the subscriptions that ask for it and the project's channels", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		subscribe(memory, project, "held", domain.WebhookEventWorkflowRunVersionHeld)
		subscribe(memory, project, "all", "*")
		subscribe(memory, project, "runs", domain.WebhookEventRunFailed, domain.WebhookEventApprovalRequested)
		subscribe(memory, testutil.ID("relay-held-other"), "other", "*")
		memory.channels = []domain.NotificationChannel{relayChannel(project), relayChannel(testutil.ID("relay-held-other"))}
		memory.events = []store.OutboxEvent{held(t, project, payload)}
		relay, _ := newTestRelay(t, memory)
		require.NoError(t, relay.Drain(context.Background()))

		require.Len(t, memory.webhooks, 2)
		subscriptions := []string{memory.webhooks[0].SubscriptionID, memory.webhooks[1].SubscriptionID}
		assert.ElementsMatch(t, []string{testutil.ID("relay-held-sub-held"), testutil.ID("relay-held-sub-all")}, subscriptions)
		for _, delivery := range memory.webhooks {
			var body map[string]any
			require.NoError(t, json.Unmarshal(delivery.Payload, &body))
			assert.Equal(t, want(memory.events[0]), body)
		}
		require.Len(t, memory.notifications, 1)
		assert.Equal(t, relayChannel(project).ID, memory.notifications[0].ChannelID)
		assert.Equal(t, domain.WebhookEventWorkflowRunVersionHeld, memory.notifications[0].EventType)
		var body map[string]any
		require.NoError(t, json.Unmarshal(memory.notifications[0].Payload, &body))
		assert.Equal(t, want(memory.events[0]), body)
	})

	t.Run("WFL-242 a project with no subscription and no channel gets nothing", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		subscribe(memory, project, "runs", domain.WebhookEventRunFailed)
		memory.events = []store.OutboxEvent{held(t, project, payload)}
		relay, _ := newTestRelay(t, memory)
		require.NoError(t, relay.Drain(context.Background()))
		assert.Empty(t, memory.webhooks)
		assert.Empty(t, memory.notifications)
	})

	t.Run("WFL-242 an event with no run, or of no project, is told to nobody", func(t *testing.T) {
		t.Parallel()
		for name, event := range map[string]store.OutboxEvent{
			"no run":     held(t, project, map[string]any{"workflow_id": payload["workflow_id"]}),
			"no project": held(t, nilUUID, payload),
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

	t.Run("WFL-242 a subscription may name the event", func(t *testing.T) {
		t.Parallel()
		assert.Contains(t, domain.SubscribableWebhookEventTypes(), domain.WebhookEventWorkflowRunVersionHeld)
	})
}
