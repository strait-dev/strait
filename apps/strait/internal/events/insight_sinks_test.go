package events

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestRelayBudgetWarning(t *testing.T) {
	t.Parallel()
	project, other := testutil.ID("relay-slo-project"), testutil.ID("relay-slo-other")
	slo, job := testutil.ID("relay-slo"), testutil.ID("relay-slo-job")
	payload := map[string]any{
		"slo_id": slo, "job_id": job, "metric": domain.SLOMetricSuccessRate, "target": 0.99, "current_value": 0.9, "budget_remaining": 0.1,
	}
	event := func(t *testing.T, projectID string, record map[string]any) store.OutboxEvent {
		t.Helper()
		return relayCapturedEvent(t, 1, projectID, store.TopicSLOBudgetWarning, "job_slo", slo, record)
	}
	subscribe := func(memory *relayMemory, projectID, label string, active bool, types ...string) {
		sub := relaySubscription(projectID, "https://example.com/"+label, types...)
		sub.ID, sub.Active = testutil.ID("relay-slo-sub-"+label), active
		memory.subscriptions = append(memory.subscriptions, sub)
	}

	t.Run("INS-062 EVT-324 DOM-102 each active subscription that asks for the warning gets one delivery", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		subscribe(memory, project, "exact", true, domain.WebhookEventSLOBudgetWarning)
		subscribe(memory, project, "all", true, "*")
		subscribe(memory, project, "both", true, domain.WebhookEventSLOBudgetWarning, "*")
		subscribe(memory, project, "runs", true, domain.WebhookEventRunFailed)
		subscribe(memory, other, "other", true, "*")
		memory.channels = []domain.NotificationChannel{relayChannel(project)}
		memory.events = []store.OutboxEvent{event(t, project, payload)}
		sent := memory.events[0]
		relay, _ := newTestRelay(t, memory)
		require.NoError(t, relay.Drain(context.Background()))

		assert.ElementsMatch(t,
			[]string{testutil.ID("relay-slo-sub-exact"), testutil.ID("relay-slo-sub-all"), testutil.ID("relay-slo-sub-both")},
			lo.Map(memory.webhooks, func(d domain.WebhookDelivery, _ int) string { return d.SubscriptionID }))
		assert.Empty(t, memory.notifications)
		for _, delivery := range memory.webhooks {
			assert.Equal(t, project, delivery.ProjectID)
			assert.Equal(t, domain.WebhookRetryPolicyExponential, delivery.RetryPolicy)
			assert.Equal(t, domain.WebhookStatusPending, delivery.Status)
			assert.NotNil(t, delivery.NextRetryAt)
			var body map[string]any
			require.NoError(t, json.Unmarshal(delivery.Payload, &body))
			assert.Equal(t, map[string]any{
				"event": domain.WebhookEventSLOBudgetWarning, "type": domain.WebhookEventSLOBudgetWarning, "project_id": project,
				"slo_id": slo, "job_id": job, "metric": domain.SLOMetricSuccessRate, "target": 0.99, "current_value": 0.9, "budget_remaining": 0.1,
				"timestamp": "2026-03-04T05:06:07Z", "event_id": domain.PublicEventID(sent.ID), "seq": float64(1), "version": float64(1),
			}, body)
		}
	})

	t.Run("INS-062 a warning of no objective or of no project is told to nobody", func(t *testing.T) {
		t.Parallel()
		for name, bad := range map[string]store.OutboxEvent{
			"no objective": event(t, project, map[string]any{"job_id": job}),
			"no project":   event(t, nilUUID, payload),
		} {
			memory := newRelayMemory()
			subscribe(memory, project, "all", true, "*")
			memory.events = []store.OutboxEvent{bad}
			relay, _ := newTestRelay(t, memory)
			require.NoError(t, relay.Drain(context.Background()), name)
			assert.Empty(t, memory.webhooks, name)
		}
	})
}

func TestRelayJobAnomaly(t *testing.T) {
	t.Parallel()
	project, job := testutil.ID("relay-anomaly-project"), testutil.ID("relay-anomaly-job")
	environment := testutil.ID("relay-anomaly-env")

	t.Run("INS-085 the channels that hear of the job's environment are told, and no subscription", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		whole, pinned, elsewhere := relayChannel(project), relayChannel(project), relayChannel(project)
		pinned.ID, pinned.EnvironmentID = testutil.ID("relay-anomaly-pinned"), environment
		elsewhere.ID, elsewhere.EnvironmentID = testutil.ID("relay-anomaly-elsewhere"), testutil.ID("relay-anomaly-env-2")
		memory.channels = []domain.NotificationChannel{whole, pinned, elsewhere, relayChannel(testutil.ID("relay-anomaly-other"))}
		memory.subscriptions = []domain.WebhookSubscription{relaySubscription(project, "https://example.com/all", "*")}
		event := relayCapturedEvent(t, 1, project, store.TopicJobAnomaly, "job_anomaly", job, map[string]any{
			"job_id": job, "metric": "failure_rate", "value": 0.5, "average": 0.1, "limit": 0.2, "runs": 40, "endpoint_health_score": 12.5,
		})
		event.EnvironmentID = environment
		memory.events = []store.OutboxEvent{event}
		relay, _ := newTestRelay(t, memory)
		require.NoError(t, relay.Drain(context.Background()))

		assert.Empty(t, memory.webhooks)
		assert.ElementsMatch(t, []string{whole.ID, pinned.ID},
			lo.Map(memory.notifications, func(d domain.NotificationDelivery, _ int) string { return d.ChannelID }))
		for _, delivery := range memory.notifications {
			assert.Equal(t, domain.NotificationEventJobAnomaly, delivery.EventType)
			var body map[string]any
			require.NoError(t, json.Unmarshal(delivery.Payload, &body))
			assert.Equal(t, map[string]any{
				"type": domain.NotificationEventJobAnomaly, "project_id": project, "job_id": job, "metric": "failure_rate",
				"value": 0.5, "average": 0.1, "limit": 0.2, "runs": float64(40), "endpoint_health_score": 12.5,
				"timestamp": "2026-03-04T05:06:07Z", "event_id": domain.PublicEventID(event.ID), "seq": float64(1), "version": float64(1),
			}, body)
		}
	})
}
