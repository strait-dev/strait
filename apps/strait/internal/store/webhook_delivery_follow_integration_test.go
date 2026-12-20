//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

const (
	oldAddress = "https://old.example.com/hook"
	newAddress = "https://new.example.com/hook"
)

// addressOf reads where a delivery goes.
func addressOf(t *testing.T, id string) string {
	t.Helper()
	var url string
	require.NoError(t, testDB.Pool.QueryRow(context.Background(), `SELECT webhook_url FROM webhook_deliveries WHERE id = $1`, id).Scan(&url))
	return url
}

// moveTo gives the subscription another address, as the change of a project admin does.
func moveTo(t *testing.T, q *store.Queries, sub *domain.WebhookSubscription, url string) {
	t.Helper()
	sub.WebhookURL = url
	require.NoError(t, q.ChangeWebhookSubscription(context.Background(), scopedProject(sub.ProjectID), sub))
}

// turn turns the subscription on or off.
func turn(t *testing.T, q *store.Queries, sub *domain.WebhookSubscription, on bool) {
	t.Helper()
	sub.Active = on
	require.NoError(t, q.ChangeWebhookSubscription(context.Background(), scopedProject(sub.ProjectID), sub))
}

func TestWebhookDeliveriesFollowTheirSubscription(t *testing.T) {
	ctx := context.Background()

	t.Run("EVT-149 a change of address moves what is pending and leaves what was sent", func(t *testing.T) {
		q := mustStore(t)
		mustClean(t, ctx)
		sub := subscribe(t, q, newID(), oldAddress)
		other := subscribe(t, q, sub.ProjectID, "https://other.example.com/hook")
		due, later := queueFor(t, q, sub, domain.WebhookStatusPending), queueFor(t, q, sub, domain.WebhookStatusPending)
		delivered, dead := queueFor(t, q, sub, domain.WebhookStatusDelivered), queueFor(t, q, sub, domain.WebhookStatusDead)
		ofOther := queueFor(t, q, other, domain.WebhookStatusPending)
		_, err := testDB.Pool.Exec(ctx, `UPDATE webhook_deliveries SET next_retry_at = now() + interval '1 hour' WHERE id = $1`, later)
		require.NoError(t, err)

		moveTo(t, q, sub, newAddress)

		assert.Equal(t, newAddress, addressOf(t, due))
		assert.Equal(t, newAddress, addressOf(t, later))
		var retryAt time.Time
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT next_retry_at FROM webhook_deliveries WHERE id = $1`, later).Scan(&retryAt))
		assert.True(t, retryAt.After(time.Now().Add(30*time.Minute)), "a retry keeps its time")
		assert.Equal(t, oldAddress, addressOf(t, delivered), "a finished delivery keeps the address it went to")
		assert.Equal(t, oldAddress, addressOf(t, dead))
		assert.Equal(t, "https://other.example.com/hook", addressOf(t, ofOther))
	})

	t.Run("EVT-149 a claimed delivery keeps its address and its outcome takes the new one", func(t *testing.T) {
		q := mustStore(t)
		mustClean(t, ctx)
		sub := subscribe(t, q, newID(), oldAddress)
		id := queueFor(t, q, sub, domain.WebhookStatusPending)
		claimed, err := q.ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{Limit: 1, PerHost: 1})
		require.NoError(t, err)
		require.Equal(t, []string{id}, claimedIDs(claimed))

		moveTo(t, q, sub, newAddress)
		assert.Equal(t, oldAddress, addressOf(t, id), "its request may be in the air")

		failed := claimed[0]
		failed.Attempts, failed.NextRetryAt = 1, new(time.Now().UTC())
		written, err := q.UpdateClaimedWebhookDeliveries(ctx, []*domain.WebhookDelivery{&failed})
		require.NoError(t, err)
		require.Equal(t, []string{id}, written)
		assert.Equal(t, newAddress, addressOf(t, id))
	})

	t.Run("EVT-149 a delivered outcome keeps the address it was sent to", func(t *testing.T) {
		q := mustStore(t)
		mustClean(t, ctx)
		sub := subscribe(t, q, newID(), oldAddress)
		id := queueFor(t, q, sub, domain.WebhookStatusPending)
		claimed, err := q.ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{Limit: 1, PerHost: 1})
		require.NoError(t, err)
		require.Len(t, claimed, 1)
		moveTo(t, q, sub, newAddress)

		sent := claimed[0]
		sent.Status, sent.Attempts, sent.DeliveredAt, sent.NextRetryAt = domain.WebhookStatusDelivered, 1, new(time.Now().UTC()), nil
		_, err = q.UpdateClaimedWebhookDeliveries(ctx, []*domain.WebhookDelivery{&sent})
		require.NoError(t, err)
		assert.Equal(t, oldAddress, addressOf(t, id))
	})

	t.Run("EVT-145 a retry and a replay go to the address the subscription has now", func(t *testing.T) {
		q := mustStore(t)
		mustClean(t, ctx)
		sub := subscribe(t, q, newID(), oldAddress)
		dead, delivered := queueFor(t, q, sub, domain.WebhookStatusDead), queueFor(t, q, sub, domain.WebhookStatusDelivered)
		moveTo(t, q, sub, newAddress)
		scope := scopedProject(sub.ProjectID)

		retried, err := q.RetryWebhookDeliveryScoped(ctx, scope, dead)
		require.NoError(t, err)
		assert.Equal(t, newAddress, retried.WebhookURL)
		replayed, err := q.ReplayWebhookDeliveryScoped(ctx, scope, delivered)
		require.NoError(t, err)
		assert.Equal(t, newAddress, replayed.WebhookURL)
		assert.Equal(t, oldAddress, addressOf(t, delivered), "the original stays as it was")
	})

	t.Run("EVT-029 EVT-145 a subscription that is off refuses a retry and a replay until it is on", func(t *testing.T) {
		q := mustStore(t)
		mustClean(t, ctx)
		sub := subscribe(t, q, newID(), oldAddress)
		dead, delivered := queueFor(t, q, sub, domain.WebhookStatusDead), queueFor(t, q, sub, domain.WebhookStatusDelivered)
		scope := scopedProject(sub.ProjectID)
		turn(t, q, sub, false)

		_, err := q.RetryWebhookDeliveryScoped(ctx, scope, dead)
		require.ErrorIs(t, err, store.ErrWebhookDeliverySubscriptionOff)
		_, err = q.ReplayWebhookDeliveryScoped(ctx, scope, delivered)
		require.ErrorIs(t, err, store.ErrWebhookDeliverySubscriptionOff)
		pending, err := q.ListWebhookDeliveriesScoped(ctx, scope, domain.WebhookStatusPending, 10, nil)
		require.NoError(t, err)
		assert.Empty(t, pending)

		turn(t, q, sub, true)
		_, err = q.RetryWebhookDeliveryScoped(ctx, scope, dead)
		require.NoError(t, err)
		_, err = q.ReplayWebhookDeliveryScoped(ctx, scope, delivered)
		require.NoError(t, err)
	})

	t.Run("EVT-029 a delivery stopped because its subscription was off is replayed once it is on", func(t *testing.T) {
		q := mustStore(t)
		mustClean(t, ctx)
		sub := subscribe(t, q, newID(), oldAddress)
		stopped := queueFor(t, q, sub, domain.WebhookStatusCanceled)
		_, err := testDB.Pool.Exec(ctx, `UPDATE webhook_deliveries SET last_error = $2 WHERE id = $1`,
			stopped, store.ErrWebhookDeliverySubscriptionOff.Error())
		require.NoError(t, err)

		replayed, err := q.ReplayWebhookDeliveryScoped(ctx, scopedProject(sub.ProjectID), stopped)
		require.NoError(t, err)
		assert.Equal(t, domain.WebhookStatusPending, replayed.Status)
	})
}

func TestWebhookDeliveriesFollowTheirSubscription_Review(t *testing.T) {
	ctx := context.Background()

	t.Run("EVT-149 a delivery moved to an address nobody approved waits for it", func(t *testing.T) {
		f := newReviewFixture(t)
		approveAddress(t, f)
		id := queueFor(t, f.q, f.sub, domain.WebhookStatusPending)
		require.Equal(t, ready, factsOf(t, id))

		moveTo(t, f.q, f.sub, newAddress)

		assert.Equal(t, parked, factsOf(t, id))
		require.Len(t, f.waiting(), 1)
		assert.Equal(t, newAddress, f.waiting()[0].WebhookURL)
	})

	t.Run("EVT-149 a delivery that waited for the old address is due when it moves to an approved one", func(t *testing.T) {
		f := newReviewFixture(t)
		id := queueFor(t, f.q, f.sub, domain.WebhookStatusPending)
		require.Equal(t, parked, factsOf(t, id), "the address of the subscription is new to the review")

		moveTo(t, f.q, f.sub, "https://other.example.com/hook")
		require.Equal(t, parked, factsOf(t, id), "the new address is not approved either")
		require.Len(t, f.waiting(), 1)
		assert.Equal(t, "https://other.example.com/hook", f.waiting()[0].WebhookURL, "it waits for the address it goes to")

		_, err := f.q.ApproveWebhookURL(ctx, f.scope, f.waiting()[0].ID, "user:admin")
		require.NoError(t, err)
		moveTo(t, f.q, f.sub, newAddress)
		require.Equal(t, parked, factsOf(t, id))
		moveTo(t, f.q, f.sub, "https://other.example.com/hook")
		assert.Equal(t, ready, factsOf(t, id))
		assert.Empty(t, f.waiting())
	})

	t.Run("EVT-149 an outcome that takes an address nobody approved waits for it", func(t *testing.T) {
		f := newReviewFixture(t)
		approveAddress(t, f)
		id := queueFor(t, f.q, f.sub, domain.WebhookStatusPending)
		claimed, err := f.q.ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{Limit: 1, PerHost: 1})
		require.NoError(t, err)
		require.Equal(t, []string{id}, claimedIDs(claimed))
		moveTo(t, f.q, f.sub, newAddress)

		back := claimed[0]
		back.NextRetryAt = new(time.Now().UTC())
		_, err = f.q.UpdateClaimedWebhookDeliveries(ctx, []*domain.WebhookDelivery{&back})
		require.NoError(t, err)
		assert.Equal(t, parked, factsOf(t, id))
	})
}

// approveAddress approves the address of the subscription of the fixture through a delivery that waits for it,
// which is removed again.
func approveAddress(t *testing.T, f *reviewFixture) {
	t.Helper()
	id := queueFor(t, f.q, f.sub, domain.WebhookStatusPending)
	waiting := f.waiting()
	require.Len(t, waiting, 1)
	_, err := f.q.ApproveWebhookURL(context.Background(), f.scope, waiting[0].ID, "user:admin")
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(context.Background(), `DELETE FROM webhook_deliveries WHERE id = $1`, id)
	require.NoError(t, err)
}

func TestWebhookSubscriptionChangeAndDelete(t *testing.T) {
	t.Run("EVT-088 EVT-149 a delete that comes during a change of address waits for it and cancels what it moved", func(t *testing.T) {
		ctx := context.Background()
		q := mustStore(t)
		mustClean(t, ctx)
		sub := subscribe(t, q, newID(), oldAddress)
		id := queueFor(t, q, sub, domain.WebhookStatusPending)
		scope := scopedProject(sub.ProjectID)

		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback(ctx) })
		changing := store.New(tx)
		locked, err := changing.LockWebhookSubscription(ctx, scope, sub.ID)
		require.NoError(t, err)

		g := tasks.New(t)
		var deleteErr error
		g.Go(func() { deleteErr = q.DeleteWebhookSubscription(ctx, scope, sub.ID) })
		awaitLockWait(t)

		locked.WebhookURL = newAddress
		require.NoError(t, changing.ChangeWebhookSubscription(ctx, scope, locked), "the change takes its rows after the subscription, as the delete does")
		require.NoError(t, tx.Commit(ctx))

		g.Wait()
		require.NoError(t, deleteErr)
		got := factsOf(t, id)
		assert.Equal(t, domain.WebhookStatusCanceled, got.Status)
		assert.Equal(t, newAddress, addressOf(t, id))
	})
}
