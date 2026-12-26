//go:build integration

package store_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

// The claims of the webhook deliveries, the notification deliveries and the aged
// dead letter rows take no row by skipping a locked one (specs/rowclaim). Nodes
// that compete for the same rows never lease one twice, and every row is sent.

// sends counts, per row, the nodes that wrote an outcome for it.
type sends struct {
	mu sync.Mutex
	n  map[string]int
}

func (s *sends) add(ids ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.n == nil {
		s.n = map[string]int{}
	}
	for _, id := range ids {
		s.n[id]++
	}
}

func TestClaimDueWebhookDeliveries_CompetingNodes(t *testing.T) {
	ctx := context.Background()

	t.Run("EVT-132 nodes that claim and settle at once deliver every row once", func(t *testing.T) {
		f := newClaimFixture(t)
		all := make([]string, 0, 6*25)
		for i := range 6 {
			all = append(all, f.due(fmt.Sprintf("https://h%d.example.com/hook", i), 25)...)
		}
		var (
			wg      = tasks.New(t)
			settled sends
		)
		for range 4 {
			wg.Go(func() {
				idle := 0
				for idle < 3 {
					got, err := f.q.ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{Limit: 9, PerHost: 4})
					if err != nil {
						t.Errorf("unexpected error: %v", err)
						return
					}
					if len(got) == 0 {
						idle++
						continue
					}
					idle = 0
					now := time.Now().UTC()
					batch := lo.Map(got, func(d domain.WebhookDelivery, _ int) *domain.WebhookDelivery {
						d.Status, d.Attempts, d.DeliveredAt = domain.WebhookStatusDelivered, d.Attempts+1, &now
						return &d
					})
					written, err := f.q.UpdateClaimedWebhookDeliveries(ctx, batch)
					require.NoError(t, err)
					assert.Len(t, written, len(batch), "an outcome was lost under a live lease")
					settled.add(written...)
				}
			})
		}
		wg.Wait()

		for _, id := range all {
			assert.Equal(t, 1, settled.n[id], "a delivery was sent %d times: %s", settled.n[id], id)
		}
		var pending int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM webhook_deliveries WHERE status <> 'delivered'`).Scan(&pending))
		assert.Zero(t, pending, "a delivery was left behind")
	})

	t.Run("EVT-132 a node that dies holding rows loses them to the next claim and cannot settle them", func(t *testing.T) {
		f := newClaimFixture(t)
		all := f.due("https://dead.example.com/hook", 8)
		dead := f.claim(domain.WebhookClaim{Limit: 8, PerHost: 8})
		require.Len(t, dead, 8)
		assert.Empty(t, f.claim(domain.WebhookClaim{Limit: 8, PerHost: 8}), "rows under a live lease were claimed again")

		_, err := testDB.Pool.Exec(ctx, `UPDATE webhook_deliveries SET lease_expires_at = now() - interval '1 second'`)
		require.NoError(t, err)
		next := f.claim(domain.WebhookClaim{Limit: 8, PerHost: 8})
		require.ElementsMatch(t, all, claimedIDs(next))

		now := time.Now().UTC()
		stale := lo.Map(dead, func(d domain.WebhookDelivery, _ int) *domain.WebhookDelivery {
			d.Status, d.DeliveredAt = domain.WebhookStatusDelivered, &now
			return &d
		})
		written, err := f.q.UpdateClaimedWebhookDeliveries(ctx, stale)
		require.NoError(t, err)
		assert.Empty(t, written, "the node that lost its lease settled a row")

		fresh := lo.Map(next, func(d domain.WebhookDelivery, _ int) *domain.WebhookDelivery {
			d.Status, d.DeliveredAt = domain.WebhookStatusDelivered, &now
			return &d
		})
		written, err = f.q.UpdateClaimedWebhookDeliveries(ctx, fresh)
		require.NoError(t, err)
		assert.ElementsMatch(t, all, written)
	})

	t.Run("EVT-132 a claim waits for a late outcome that holds an expired row and takes it", func(t *testing.T) {
		f := newClaimFixture(t)
		all := f.due("https://slow.example.com/hook", 3)
		held := f.claim(domain.WebhookClaim{Limit: 3, PerHost: 3})
		require.Len(t, held, 3)
		_, err := testDB.Pool.Exec(ctx, `UPDATE webhook_deliveries SET lease_expires_at = now() - interval '1 second'`)
		require.NoError(t, err)

		// The first node's outcome write is open in a transaction, as when its
		// commit is slow, while a second node claims the expired rows.
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		now := time.Now().UTC()
		late := lo.Map(held, func(d domain.WebhookDelivery, _ int) *domain.WebhookDelivery {
			d.Status, d.DeliveredAt = domain.WebhookStatusDelivered, &now
			return &d
		})
		written, err := store.New(tx).UpdateClaimedWebhookDeliveries(ctx, late)
		require.NoError(t, err)
		require.ElementsMatch(t, all, written)

		var (
			wg      = tasks.New(t)
			claimed []domain.WebhookDelivery
		)
		wg.Go(func() { claimed = f.claim(domain.WebhookClaim{Limit: 3, PerHost: 3}) })
		require.Eventually(t, func() bool {
			var waiting int
			err := testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting)
			return err == nil && waiting > 0
		}, 10*time.Second, 10*time.Millisecond, "the claim did not wait for the outcome")
		require.NoError(t, tx.Commit(ctx))
		wg.Wait()

		assert.Empty(t, claimed, "a row the first node delivered was claimed again")
	})
}

func TestWebhookDeliveryWriters_NeverWaitOnEachOther(t *testing.T) {
	ctx := context.Background()

	t.Run("EVT-132 claims, outcomes, stuck resets and cleanup running at once raise no deadlock and lose no delivery", func(t *testing.T) {
		f := newClaimFixture(t)
		all := make([]string, 0, 6*40)
		for i := range 6 {
			all = append(all, f.due(fmt.Sprintf("https://w%d.example.com/hook", i), 40)...)
		}

		var (
			nodes, upkeep = tasks.New(t), tasks.New(t)
			settled       sends
			stop          atomic.Bool
		)
		node := func() {
			idle := 0
			for idle < 4 {
				got, err := f.q.ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{Limit: 12, PerHost: 6})
				if err != nil {
					t.Errorf("unexpected error: %v", err)
					return
				}
				if len(got) == 0 {
					idle++
					continue
				}
				idle = 0
				now := time.Now().UTC()
				batch := lo.Map(got, func(d domain.WebhookDelivery, _ int) *domain.WebhookDelivery {
					d.Status, d.Attempts, d.DeliveredAt = domain.WebhookStatusDelivered, d.Attempts+1, &now
					return &d
				})
				written, err := f.q.UpdateClaimedWebhookDeliveries(ctx, batch)
				require.NoError(t, err)
				settled.add(written...)
			}
		}
		for range 4 {
			nodes.Go(node)
		}
		upkeep.Go(func() {
			for !stop.Load() {
				_, err := f.q.ResetStuckWebhookDeliveries(ctx)
				assert.NoError(t, err)
			}
		})
		upkeep.Go(func() {
			for !stop.Load() {
				_, err := f.q.DeleteOldWebhookDeliveries(ctx, time.Now().UTC().Add(time.Hour), 25)
				assert.NoError(t, err)
			}
		})
		nodes.Wait()
		stop.Store(true)
		upkeep.Wait()

		for _, id := range all {
			assert.Equal(t, 1, settled.n[id], "a delivery was sent %d times: %s", settled.n[id], id)
		}
	})
}
