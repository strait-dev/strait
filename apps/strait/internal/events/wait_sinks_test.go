package events

import (
	"context"
	"testing"
	"time"

	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func relayWaitEvent(t *testing.T, seq int, projectID, triggerID string) store.OutboxEvent {
	t.Helper()
	return relayCapturedEvent(t, seq, projectID, "event_trigger.created", "event_trigger", triggerID,
		map[string]any{"event_trigger_id": triggerID, "project_id": projectID, "state": "waiting"})
}

func TestRelayEventWaitNotification(t *testing.T) {
	t.Parallel()
	project, other := testutil.ID("relay-wait-project"), testutil.ID("relay-wait-other")
	wait := func(projectID, key, url string) store.OutboxEventWait {
		return store.OutboxEventWait{
			ProjectID: projectID, EventKey: key, NotifyURL: url,
			ExpiresAt: time.Date(2026, 6, 7, 9, 0, 0, 123456000, time.FixedZone("offset", -3*60*60)),
		}
	}
	drain := func(t *testing.T, eventProject string, waits map[string]store.OutboxEventWait) *relayMemory {
		t.Helper()
		memory := newRelayMemory()
		memory.waits = waits
		memory.events = []store.OutboxEvent{relayWaitEvent(t, 1, eventProject, "wait-1")}
		relay, _ := newTestRelay(t, memory)
		require.NoError(t, relay.Drain(context.Background()))
		return memory
	}

	t.Run("PIPE-102 the notification says where to send the event, escaped", func(t *testing.T) {
		t.Parallel()
		memory := drain(t, project, map[string]store.OutboxEventWait{"wait-1": wait(project, `order "7"<&>`, "https://example.com/w")})

		require.Len(t, memory.webhooks, 1)
		delivery := memory.webhooks[0]
		assert.Equal(t, "wait-1", delivery.EventTriggerID)
		assert.Empty(t, delivery.SubscriptionID)
		assert.Equal(t, project, delivery.ProjectID)
		assert.Equal(t, "event:"+memory.events[0].ID+":wait-1", delivery.DedupeKey)
		assert.JSONEq(t, `{"event_key":"order \"7\"<&>","trigger_id":"wait-1","project_id":"`+project+`",`+
			`"expires_at":"2026-06-07T12:00:00.123456Z","callback_url":"/v1/events/order \"7\"<&>/send"}`, string(delivery.Payload))
	})

	for name, tc := range map[string]struct {
		eventProject string
		waits        map[string]store.OutboxEventWait
	}{
		"PIPE-102 a wait with no notify URL is not announced": {
			eventProject: project, waits: map[string]store.OutboxEventWait{"wait-1": wait(project, "k", "")},
		},
		"PIPE-102 a wait that is gone is not announced": {eventProject: project},
		"EVT-038 a wait of another project than the event is not announced": {
			eventProject: project, waits: map[string]store.OutboxEventWait{"wait-1": wait(other, "k", "https://example.com/w")},
		},
		"EVT-038 an event with no project is not announced": {
			eventProject: uuid.Nil.String(), waits: map[string]store.OutboxEventWait{"wait-1": wait(uuid.Nil.String(), "k", "https://example.com/w")},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			memory := drain(t, tc.eventProject, tc.waits)
			assert.Empty(t, memory.webhooks)
		})
	}
}
