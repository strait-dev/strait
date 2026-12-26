package events

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestRelayApprovalWebhooks(t *testing.T) {
	t.Parallel()
	project, approval := testutil.ID("relay-appr-project"), testutil.ID("relay-appr")
	for _, tc := range []struct{ topic, state, want string }{
		{store.TopicApprovalCreated, "pending", domain.WebhookEventApprovalRequested},
		{store.TopicApprovalEscalated, "pending", domain.WebhookEventApprovalEscalated},
		{store.TopicApprovalStateChanged, "approved", domain.WebhookEventApprovalApproved},
		{store.TopicApprovalStateChanged, "rejected", domain.WebhookEventApprovalRejected},
		{store.TopicApprovalStateChanged, "expired", domain.WebhookEventApprovalExpired},
		{store.TopicApprovalStateChanged, "canceled", domain.WebhookEventApprovalCanceled},
		{store.TopicApprovalStateChanged, "from a newer version", ""},
	} {
		t.Run(tc.topic+" "+tc.state, func(t *testing.T) {
			t.Parallel()
			memory := newRelayMemory()
			subscribe := func(projectID, url string, types ...string) {
				sub := relaySubscription(projectID, "https://example.com/"+url, types...)
				sub.ID = testutil.ID("relay-appr-sub-" + url)
				memory.subscriptions = append(memory.subscriptions, sub)
			}
			if tc.want != "" {
				subscribe(project, "this", tc.want)
			}
			subscribe(project, "runs", domain.WebhookEventRunFailed, domain.WebhookEventRunCompleted)
			subscribe(testutil.ID("relay-appr-other"), "other", "*")
			memory.channels = []domain.NotificationChannel{relayChannel(project)}
			memory.events = []store.OutboxEvent{relayCapturedEvent(t, 1, project, tc.topic, "approval", approval, map[string]any{
				"approval_id": approval, "project_id": project, "run_id": testutil.ID("relay-appr-run"), "action_id": testutil.ID("relay-appr-action"),
				"state": tc.state, "reason_code": "too_risky",
			})}
			relay, _ := newTestRelay(t, memory)
			require.NoError(t, relay.Drain(context.Background()))

			assert.Empty(t, memory.notifications, "the module tells the channels itself")
			if tc.want == "" {
				assert.Empty(t, memory.webhooks)
				return
			}
			require.Len(t, memory.webhooks, 1)
			assert.Equal(t, testutil.ID("relay-appr-sub-this"), memory.webhooks[0].SubscriptionID)
			var body map[string]any
			require.NoError(t, json.Unmarshal(memory.webhooks[0].Payload, &body))
			assert.Equal(t, map[string]any{
				"type": tc.want, "project_id": project, "approval_id": approval, "run_id": testutil.ID("relay-appr-run"),
				"action_id": testutil.ID("relay-appr-action"), "status": tc.state, "reason_code": "too_risky", "timestamp": "2026-03-04T05:06:07Z",
				"event_id": domain.PublicEventID(memory.events[0].ID), "seq": float64(1), "version": float64(1),
			}, body)
		})
	}
}

// EVT-359: a live update names the kind of object that changed: the runs of every kind are one, and so are the waits.
func TestRelayLiveUpdateTables_EVT359(t *testing.T) {
	t.Parallel()
	for aggregate, want := range map[string]string{
		"run": "runs", "pipeline_run": "runs", "event_trigger": "waits", approvalAggregate: "approvals",
	} {
		message, sent := realtimeMessage(store.OutboxEvent{
			ID: domain.NewIDString(), Seq: 1, Topic: aggregate + ".created", ProjectID: testutil.ID("live-tables"),
			AggregateType: aggregate, AggregateID: domain.NewIDString(), Payload: json.RawMessage(`{"kind":"pipeline"}`),
		})
		require.True(t, sent, aggregate)
		var update struct {
			Table  string `json:"table"`
			Action string `json:"action"`
		}
		require.NoError(t, json.Unmarshal(message.Data, &update))
		assert.Equal(t, want, update.Table, aggregate)
		assert.Equal(t, "insert", update.Action, aggregate)
	}
}

// APPR-060: an approval can be asked for, decided by someone else or escalated while its run stays where it is. A page that
// shows it hears of each of these, and of nothing that only an approver may read.
func TestRelayApprovalLiveUpdates(t *testing.T) {
	t.Parallel()
	project, approval, run := testutil.ID("live-appr-project"), testutil.ID("live-appr"), testutil.ID("live-appr-run")
	for topic, sent := range map[string]string{
		store.TopicApprovalCreated:      "approval.created",
		store.TopicApprovalStateChanged: "approval.status_changed",
		store.TopicApprovalEscalated:    "approval.escalated",
	} {
		t.Run(topic, func(t *testing.T) {
			t.Parallel()
			memory := newRelayMemory()
			memory.events = []store.OutboxEvent{relayCapturedEvent(t, 1, project, topic, "approval", approval, map[string]any{
				"approval_id": approval, "project_id": project, "run_id": run, "action_id": testutil.ID("live-appr-action"),
				"state": "pending", "reason_code": "too_risky", "expires_at": "2026-03-04T06:00:00Z",
			})}
			relay, sinks := newTestRelay(t, memory)
			require.NoError(t, relay.Drain(t.Context()))

			require.Len(t, sinks.messages, 1)
			assert.Equal(t, domain.RealtimeChannel(project, domain.RealtimeEventTriggers), sinks.messages[0].Channel, "no other project hears it")
			var update struct {
				Table       string         `json:"table"`
				Topic       string         `json:"topic"`
				AggregateID string         `json:"aggregate_id"`
				Record      map[string]any `json:"record"`
			}
			require.NoError(t, json.Unmarshal(sinks.messages[0].Data, &update))
			assert.Equal(t, "approvals", update.Table)
			assert.Equal(t, sent, update.Topic)
			assert.Equal(t, publicid.Encode(domain.IDPrefixApproval, approval), update.AggregateID)
			assert.Equal(t, map[string]any{
				"approval_id": publicid.Encode(domain.IDPrefixApproval, approval), "run_id": publicid.Encode(domain.IDPrefixRun, run),
				"project_id": publicid.Encode(domain.IDPrefixProject, project), "status": "pending", "expires_at": "2026-03-04T06:00:00Z",
			}, update.Record)
		})
	}
}
