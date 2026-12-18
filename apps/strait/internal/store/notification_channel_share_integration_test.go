//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// TestNotificationClaimKeepsAChannelToItsShare pins what one claim takes when the
// channels have a share of the worker's sends.
func TestNotificationClaimKeepsAChannelToItsShare(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	projectID := testutil.ID("proj-share-" + newID())
	channel := func(name string) string {
		t.Helper()
		ch := &domain.NotificationChannel{
			ProjectID: projectID, ChannelType: domain.ChannelTypeWebhook, Name: name, Config: []byte(`{}`), Enabled: true,
		}
		require.NoError(t, q.CreateNotificationChannel(ctx, ch))
		return ch.ID
	}
	hanging, quick, idle := channel("hanging"), channel("quick"), channel("idle")
	// Deliveries are due in the order they are named, the oldest first.
	var ids []string
	add := func(channelID string, n int) {
		t.Helper()
		for range n {
			d := &domain.NotificationDelivery{
				ChannelID: channelID, ProjectID: projectID, EventType: domain.NotificationEventApprovalRequested,
				Payload: json.RawMessage(`{}`), Status: "pending", MaxAttempts: 3,
			}
			require.NoError(t, q.CreateNotificationDelivery(ctx, d))
			ids = append(ids, d.ID)
			_, err := testDB.Pool.Exec(ctx, `UPDATE notification_deliveries SET created_at = now() - interval '1 day' + make_interval(secs => $2) WHERE id = $1`, d.ID, len(ids))
			require.NoError(t, err)
		}
	}
	add(hanging, 20)
	add(quick, 1)
	add(hanging, 1)
	add(quick, 3)
	add(idle, 1)

	release := func(t *testing.T) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, `UPDATE notification_deliveries SET status = 'pending', claim_token = NULL, lease_expires_at = NULL`)
		require.NoError(t, err)
	}
	for _, tc := range []struct {
		name string
		room store.NotificationRoom
		want []int // by the order they were added
	}{
		{"a backlog takes its share and hides nobody", store.NotificationRoom{Total: 8, PerChannel: 2}, []int{0, 1, 20, 22, 25}},
		{
			"a channel at its limit is left out",
			store.NotificationRoom{Total: 8, PerChannel: 2, Sending: map[string]int{hanging: 2}},
			[]int{20, 22, 25},
		},
		{
			"a channel takes the rest of its share",
			store.NotificationRoom{Total: 8, PerChannel: 2, Sending: map[string]int{hanging: 1, quick: 1}},
			[]int{0, 20, 25},
		},
		{
			"the oldest go first when there is not room for all",
			store.NotificationRoom{Total: 1, PerChannel: 2, Sending: map[string]int{hanging: 2}},
			[]int{20},
		},
		{"no share leaves one channel every slot", store.NotificationRoom{Total: 8}, []int{0, 1, 2, 3, 4, 5, 6, 7}},
	} {
		t.Run("EVT-351 "+tc.name, func(t *testing.T) {
			release(t)

			claimed, err := q.ClaimPendingNotificationDeliveries(ctx, tc.room, time.Minute)

			require.NoError(t, err)
			want := lo.Map(tc.want, func(i, _ int) string { return ids[i] })
			assert.ElementsMatch(t, want, lo.Map(claimed, func(d domain.NotificationDelivery, _ int) string { return d.ID }))
			var leased int
			require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM notification_deliveries WHERE status = 'processing'`).Scan(&leased))
			assert.Equal(t, len(tc.want), leased, "a delivery was leased and not handed out")
		})
	}

	t.Run("EVT-351 an ended lease and a retry that is due count toward the share", func(t *testing.T) {
		release(t)
		_, err := testDB.Pool.Exec(ctx, `
			UPDATE notification_deliveries SET status = 'processing', claim_token = 'dead', lease_expires_at = now() - interval '1 second'
			WHERE id = $1`, ids[0])
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `UPDATE notification_deliveries SET next_retry_at = now() + interval '1 hour' WHERE id = $1`, ids[1])
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `UPDATE notification_deliveries SET next_retry_at = now() - interval '1 second' WHERE id = $1`, ids[2])
		require.NoError(t, err)

		claimed, err := q.ClaimPendingNotificationDeliveries(ctx, store.NotificationRoom{Total: 8, PerChannel: 2, Sending: map[string]int{quick: 2}}, time.Minute)

		require.NoError(t, err)
		assert.ElementsMatch(t, []string{ids[0], ids[2], ids[25]}, lo.Map(claimed, func(d domain.NotificationDelivery, _ int) string { return d.ID }))
	})
}

func TestNotificationsWaitWhileDeliveriesArePaused_EVT134(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	ch := &domain.NotificationChannel{
		ProjectID: testutil.ID("proj-pause-" + newID()), ChannelType: domain.ChannelTypeWebhook, Name: "ops",
		Config: []byte(`{}`), Enabled: true,
	}
	require.NoError(t, q.CreateNotificationChannel(ctx, ch))
	var ids []string
	for range 2 {
		d := &domain.NotificationDelivery{
			ChannelID: ch.ID, ProjectID: ch.ProjectID, EventType: domain.NotificationEventApprovalRequested,
			Payload: json.RawMessage(`{}`), Status: "pending", MaxAttempts: 3,
		}
		require.NoError(t, q.CreateNotificationDelivery(ctx, d))
		ids = append(ids, d.ID)
	}
	// One of the two was being sent by a node that died.
	_, err := testDB.Pool.Exec(ctx, `
		UPDATE notification_deliveries SET status = 'processing', claim_token = 'dead', lease_expires_at = now() - interval '1 second'
		WHERE id = $1`, ids[0])
	require.NoError(t, err)
	_, err = q.PauseDeliveries(ctx, "operator", "incident")
	require.NoError(t, err)
	room := store.NotificationRoom{Total: 8}

	claimed, err := q.ClaimPendingNotificationDeliveries(ctx, room, time.Minute)

	require.NoError(t, err)
	assert.Empty(t, claimed)

	_, err = q.ResumeDeliveries(ctx)
	require.NoError(t, err)
	claimed, err = q.ClaimPendingNotificationDeliveries(ctx, room, time.Minute)
	require.NoError(t, err)
	assert.ElementsMatch(t, ids, lo.Map(claimed, func(d domain.NotificationDelivery, _ int) string { return d.ID }))
	for _, d := range claimed {
		assert.Zero(t, d.Attempts, "the pause used an attempt")
	}
}
