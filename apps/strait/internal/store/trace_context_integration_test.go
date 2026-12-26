//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// OBS-012: a claim of a delivery returns the trace of the event it announces, or of its run when the event is gone,
// and no trace for a delivery that has neither.
func TestOBS012_AClaimedDeliveryHasTheTraceOfItsEvent(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	const eventTrace = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	const runTrace = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00"
	job := testutil.MustCreateJob(t, ctx, q, nil)
	run := testutil.MustCreateRun(t, ctx, q, job, nil)
	_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET metadata = jsonb_build_object('_trace_parent', $2::text) WHERE id = $1`, run.ID, runTrace)
	require.NoError(t, err)
	var event string
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload, trace_context)
		VALUES ($1, 'run.completed', 'run', $2, '{}', $3) RETURNING id::text`, job.ProjectID, run.ID, eventTrace).Scan(&event))

	t.Run("webhook", func(t *testing.T) {
		want := map[string]string{}
		for name, args := range map[string][]any{
			"event": {event, run.ID, eventTrace}, "event gone": {newID(), run.ID, runTrace}, "neither": {nil, nil, ""},
		} {
			var id string
			require.NoError(t, testDB.Pool.QueryRow(ctx, `
				INSERT INTO webhook_deliveries (project_id, webhook_url, status, next_retry_at, event_id, run_id)
				VALUES ($1, 'https://hook.example.com/' || $4::text, 'pending', now() - interval '1 second', $2, $3) RETURNING id::text`,
				job.ProjectID, args[0], args[1], newID()).Scan(&id), name)
			want[id], _ = args[2].(string)
		}
		claimed, err := q.ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{Limit: 10, PerHost: 10, Lease: time.Minute})
		require.NoError(t, err)
		got := map[string]string{}
		for i := range claimed {
			got[claimed[i].ID] = claimed[i].Traceparent
		}
		assert.Equal(t, want, got)
	})

	t.Run("notification", func(t *testing.T) {
		channel := &domain.NotificationChannel{
			ProjectID: job.ProjectID, ChannelType: domain.ChannelTypeWebhook, Name: "traced", Config: []byte(`{}`), Enabled: true,
		}
		require.NoError(t, q.CreateNotificationChannel(ctx, channel))
		want := map[string]string{}
		for key, trace := range map[string]string{"event:" + event + ":" + channel.ID: eventTrace, "event:" + newID() + ":x": "", "event:not-an-id:x": "", "": ""} {
			delivery := &domain.NotificationDelivery{
				ChannelID: channel.ID, ProjectID: job.ProjectID, EventType: domain.NotificationEventApprovalRequested,
				Payload: json.RawMessage(`{}`), Status: "pending", MaxAttempts: 3, DedupeKey: key,
			}
			require.NoError(t, q.CreateNotificationDelivery(ctx, delivery))
			want[delivery.ID] = trace
		}
		claimed, err := q.ClaimPendingNotificationDeliveries(ctx, store.NotificationRoom{Total: 10}, time.Minute)
		require.NoError(t, err)
		got := map[string]string{}
		for i := range claimed {
			got[claimed[i].ID] = claimed[i].Traceparent
		}
		assert.Equal(t, want, got)
	})
}
