package events

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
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
			`"expires_at":"2026-06-07T12:00:00.123456Z","callback_url":"/v1/events/order \"7\"<&>/send",`+
			`"event_id":"`+domain.PublicEventID(memory.events[0].ID)+`","seq":1,"version":1}`, string(delivery.Payload))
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

func TestRelayClosedEventWaitAnalytics(t *testing.T) {
	t.Parallel()
	project, other := testutil.ID("relay-closed-project"), testutil.ID("relay-closed-other")
	requested := pipelineEventTime.Add(-time.Minute)
	received := requested.Add(15 * time.Second)

	export := func(t *testing.T, eventProject, state string, receivedAt *time.Time, wait *store.OutboxEventWait) []any {
		t.Helper()
		memory := newRelayMemory()
		if wait != nil {
			memory.waits = map[string]store.OutboxEventWait{"wait-1": *wait}
		}
		memory.events = []store.OutboxEvent{relayCapturedEvent(t, 1, eventProject, "event_trigger.state_changed", "event_trigger", "wait-1",
			map[string]any{"event_trigger_id": "wait-1", "project_id": eventProject, "state": state, "received_at": receivedAt})}
		analytics := &relayRecords{}
		relay, _ := newTestRelay(t, memory, func(c *Config) { c.Analytics = analytics })
		require.NoError(t, relay.Drain(context.Background()))
		require.NoError(t, relay.ExportPending(context.Background()))
		return analytics.records
	}
	waitOf := func(projectID, triggerType string) *store.OutboxEventWait {
		return &store.OutboxEventWait{
			ProjectID: projectID, EventKey: "k", SourceType: domain.EventSourceJobRun,
			TriggerType: triggerType, TimeoutSecs: 60, RequestedAt: requested,
		}
	}
	record := func(status string, waited time.Duration, receivedAt *time.Time) clickhouse.EventTriggerEventRecord {
		return clickhouse.EventTriggerEventRecord{
			TriggerID: "wait-1", EventKey: "k", ProjectID: project, SourceType: domain.EventSourceJobRun,
			Status: status, TimeoutSecs: 60, WaitDurationMs: uint64(waited.Milliseconds()),
			CreatedAt: requested, ReceivedAt: receivedAt,
		}
	}

	t.Run("EVT-220 a received wait is exported with how long it waited", func(t *testing.T) {
		t.Parallel()
		rows := export(t, project, "received", &received, waitOf(project, domain.TriggerTypeEvent))
		assert.Equal(t, []any{record("received", 15*time.Second, &received)}, rows)
	})
	t.Run("EVT-220 a timed out wait is exported as waiting until the change", func(t *testing.T) {
		t.Parallel()
		rows := export(t, project, "timed_out", nil, waitOf(project, domain.TriggerTypeEvent))
		assert.Equal(t, []any{record("timed_out", time.Minute, nil)}, rows)
	})

	for name, tc := range map[string]struct {
		eventProject, state string
		wait                *store.OutboxEventWait
	}{
		"EVT-220 a canceled wait is not exported":                          {project, "canceled", waitOf(project, domain.TriggerTypeEvent)},
		"EVT-220 a sleep that ended received no event":                     {project, "received", waitOf(project, domain.TriggerTypeSleep)},
		"EVT-220 a wait that is gone is not exported":                      {project, "received", nil},
		"EVT-038 a wait of another project than the event is not exported": {project, "received", waitOf(other, domain.TriggerTypeEvent)},
		"EVT-038 an event with no project is not exported":                 {uuid.Nil.String(), "received", waitOf(uuid.Nil.String(), domain.TriggerTypeEvent)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Empty(t, export(t, tc.eventProject, tc.state, &received, tc.wait))
		})
	}
}
