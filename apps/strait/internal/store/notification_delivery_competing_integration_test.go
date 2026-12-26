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
	"strait/internal/testutil/tasks"
)

func TestClaimPendingNotificationDeliveries_CompetingNodes(t *testing.T) {
	ctx := context.Background()

	newDeliveries := func(t *testing.T, n int) (*store.Queries, []string) {
		t.Helper()
		q := mustStore(t)
		mustClean(t, ctx)
		projectID := testutil.ID("proj-nd-" + newID())
		ch := &domain.NotificationChannel{
			ProjectID: projectID, ChannelType: domain.ChannelTypeWebhook, Name: "ch", Config: []byte(`{}`), Enabled: true,
		}
		require.NoError(t, q.CreateNotificationChannel(ctx, ch))
		ids := make([]string, n)
		for i := range n {
			d := &domain.NotificationDelivery{
				ChannelID: ch.ID, ProjectID: projectID, EventType: domain.NotificationEventApprovalRequested,
				Payload: json.RawMessage(`{}`), Status: "pending", MaxAttempts: 3,
			}
			require.NoError(t, q.CreateNotificationDelivery(ctx, d))
			ids[i] = d.ID
		}
		return q, ids
	}
	settle := func(q *store.Queries, d domain.NotificationDelivery) (bool, error) {
		now := time.Now().UTC()
		d.Status, d.Attempts, d.DeliveredAt = "delivered", d.Attempts+1, &now
		return q.UpdateClaimedNotificationDelivery(ctx, &d)
	}

	t.Run("EVT-132 nodes that claim and settle at once deliver every row once", func(t *testing.T) {
		q, all := newDeliveries(t, 120)
		var (
			wg      = tasks.New(t)
			settled sends
		)
		for range 4 {
			wg.Go(func() {
				idle := 0
				for idle < 3 {
					got, err := q.ClaimPendingNotificationDeliveries(ctx, store.NotificationRoom{Total: 11}, time.Minute)
					if err != nil {
						t.Errorf("unexpected error: %v", err)
						return
					}
					if len(got) == 0 {
						idle++
						continue
					}
					idle = 0
					for _, d := range got {
						ok, err := settle(q, d)
						require.NoError(t, err)
						assert.True(t, ok, "an outcome was lost under a live lease")
						settled.add(d.ID)
					}
				}
			})
		}
		wg.Wait()

		for _, id := range all {
			assert.Equal(t, 1, settled.n[id], "a delivery was sent %d times: %s", settled.n[id], id)
		}
	})

	t.Run("EVT-132 a node that dies holding rows loses them to the next claim and cannot settle them", func(t *testing.T) {
		q, all := newDeliveries(t, 6)
		dead, err := q.ClaimPendingNotificationDeliveries(ctx, store.NotificationRoom{Total: 6}, time.Minute)
		require.NoError(t, err)
		require.Len(t, dead, 6)
		again, err := q.ClaimPendingNotificationDeliveries(ctx, store.NotificationRoom{Total: 6}, time.Minute)
		require.NoError(t, err)
		assert.Empty(t, again, "rows under a live lease were claimed again")

		_, err = testDB.Pool.Exec(ctx, `UPDATE notification_deliveries SET lease_expires_at = now() - interval '1 second'`)
		require.NoError(t, err)
		next, err := q.ClaimPendingNotificationDeliveries(ctx, store.NotificationRoom{Total: 6}, time.Minute)
		require.NoError(t, err)
		require.ElementsMatch(t, all, lo.Map(next, func(d domain.NotificationDelivery, _ int) string { return d.ID }))

		for _, d := range dead {
			ok, err := settle(q, d)
			require.NoError(t, err)
			assert.False(t, ok, "the node that lost its lease settled a row")
		}
		for _, d := range next {
			ok, err := settle(q, d)
			require.NoError(t, err)
			assert.True(t, ok)
		}
	})
}
