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
			subscribe(project, "runs", domain.WebhookEventRunFailed, domain.WebhookEventPipelineFailed)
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
				"action_id": testutil.ID("relay-appr-action"), "state": tc.state, "reason_code": "too_risky", "timestamp": "2026-03-04T05:06:07Z",
				"event_id": domain.PublicEventID(memory.events[0].ID), "seq": float64(1), "version": float64(1),
			}, body)
		})
	}
}
