//go:build integration

package events_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// A delivery names the outbox event it announces, from the row the relay writes
// to the delivery the worker claims to send.
func TestRelayDeliveriesNameTheirEvent(t *testing.T) {
	f := newOutboxFixture(t)
	f.addDeliveryTargets(t, f.project)
	require.NoError(t, f.queries.CreateWebhookSubscription(f.ctx, &domain.WebhookSubscription{
		ProjectID: f.project, WebhookURL: "https://example.com/second",
		EventTypes: []string{"run.canceled"}, Secret: "whsec_test", Active: true,
	}))
	run := f.finishedRun(t, f.job)
	waiting := &domain.EventTrigger{
		ID: "evt:" + uuid.Must(uuid.NewV7()).String(), EventKey: "named", ProjectID: f.project,
		SourceType: domain.EventSourceJobRun, Status: domain.EventTriggerStatusWaiting, TimeoutSecs: 60,
		RequestedAt: time.Now().UTC(), ExpiresAt: time.Now().UTC().Add(time.Hour), NotifyURL: "https://example.com/waits",
	}
	require.NoError(t, f.queries.CreateEventTrigger(f.ctx, waiting))

	relay, _ := f.relay(t)
	require.NoError(t, relay.Drain(f.ctx))

	eventOf := func(topic, aggregateID string) string {
		var id string
		require.NoError(t, eventsDB.Pool.QueryRow(f.ctx,
			`SELECT id::text FROM event_outbox WHERE topic = $1 AND aggregate_id = $2`, topic, aggregateID).Scan(&id))
		return id
	}
	runEvent := eventOf("run.state_changed", run.ID)
	waitEvent := eventOf("event_trigger.created", waiting.ID)
	claimed := func() []domain.WebhookDelivery {
		deliveries, err := f.queries.ClaimDueWebhookDeliveries(f.ctx, domain.WebhookClaim{Limit: 100, Lease: time.Minute})
		require.NoError(t, err)
		return lo.Filter(deliveries, func(d domain.WebhookDelivery, _ int) bool { return d.ProjectID == f.project })
	}
	first := claimed()

	t.Run("EVT-121 every delivery of a run's change carries that change's event", func(t *testing.T) {
		runDeliveries := lo.Filter(first, func(d domain.WebhookDelivery, _ int) bool { return d.RunID == run.ID })
		require.Len(t, runDeliveries, 2)
		for _, d := range runDeliveries {
			assert.Equal(t, runEvent, d.EventID)
		}
	})

	t.Run("EVT-121 a wait's notification carries the event of its creation", func(t *testing.T) {
		notification, found := lo.Find(first, func(d domain.WebhookDelivery) bool { return d.EventTriggerID == waiting.ID })
		require.True(t, found)
		assert.Equal(t, waitEvent, notification.EventID)
	})

	t.Run("EVT-121 a replay carries the event of the delivery it repeats", func(t *testing.T) {
		original, found := lo.Find(first, func(d domain.WebhookDelivery) bool { return d.RunID == run.ID })
		require.True(t, found)
		replay, err := f.queries.ReplayWebhookDeliveryScoped(f.ctx, testutil.AccessProjectScope(f.project), original.ID)
		require.NoError(t, err)

		sent, found := lo.Find(claimed(), func(d domain.WebhookDelivery) bool { return d.ID == replay.ID })
		require.True(t, found)
		assert.Equal(t, runEvent, sent.EventID)
	})
}
