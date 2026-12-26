//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"errors"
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

func TestWebhookSubscriptionCRUD(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	sub := &domain.WebhookSubscription{
		ProjectID:  testutil.ID("project-webhook-subscriptions"),
		WebhookURL: "https://example.com/hook",
		EventTypes: []string{"run.completed", "run.failed"},
		Secret:     "secret-1",
		Active:     true,
	}
	require.NoError(t, q.CreateWebhookSubscription(ctx, sub))
	require.NotEmpty(t, sub.ID)

	subs, err := q.ListWebhookSubscriptions(ctx, sub.ProjectID)
	require.NoError(t, err)
	require.Len(t, subs, 1)
	require.Equal(t, sub.ID,

		subs[0].
			ID)
	require.NoError(t, q.DeleteWebhookSubscription(ctx, scopedProject(sub.ProjectID), sub.ID))

	_, err = q.GetWebhookSubscription(ctx, sub.ID)
	require.ErrorIs(t, err, store.
		ErrWebhookSubscriptionNotFound)
}

// subscribe adds an active subscription to the project.
func subscribe(t *testing.T, q *store.Queries, projectID, url string) *domain.WebhookSubscription {
	t.Helper()
	sub := &domain.WebhookSubscription{
		ProjectID: projectID, WebhookURL: url, EventTypes: []string{domain.WebhookEventRunCompleted}, Secret: "secret-1", Active: true,
	}
	require.NoError(t, q.CreateWebhookSubscription(context.Background(), sub))
	return sub
}

// queueFor queues one due delivery of the subscription.
func queueFor(t *testing.T, q *store.Queries, sub *domain.WebhookSubscription, status string) string {
	t.Helper()
	d := &domain.WebhookDelivery{
		SubscriptionID: sub.ID, WebhookURL: sub.WebhookURL, Status: status, MaxAttempts: 5,
		Payload: json.RawMessage(`{"type":"run.completed"}`),
	}
	if status == domain.WebhookStatusPending {
		d.NextRetryAt = new(time.Now().UTC().Add(-time.Minute))
	}
	require.NoError(t, q.CreateWebhookDelivery(context.Background(), d))
	return d.ID
}

// deliveryFacts is what decides whether a delivery is sent.
type deliveryFacts struct {
	Status, WaitingFor string
	Due, Claimed       bool
	Attempts           int
}

func factsOf(t *testing.T, id string) deliveryFacts {
	t.Helper()
	var got deliveryFacts
	require.NoError(t, testDB.Pool.QueryRow(context.Background(), `
		SELECT status, COALESCE(waiting_for, ''), next_retry_at IS NOT NULL, claim_token IS NOT NULL, attempts
		FROM webhook_deliveries WHERE id = $1`, id).
		Scan(&got.Status, &got.WaitingFor, &got.Due, &got.Claimed, &got.Attempts))
	return got
}

func TestDeleteWebhookSubscription_CancelsPending(t *testing.T) {
	ctx := context.Background()
	canceled := deliveryFacts{Status: domain.WebhookStatusCanceled}
	due := deliveryFacts{Status: domain.WebhookStatusPending, Due: true}

	t.Run("EVT-088 the delete cancels what is pending and leaves the rest", func(t *testing.T) {
		q := mustStore(t)
		mustClean(t, ctx)
		projectID := newID()
		sub, other := subscribe(t, q, projectID, "https://a.example.com/hook"), subscribe(t, q, projectID, "https://b.example.com/hook")
		foreign := subscribe(t, q, newID(), "https://a.example.com/hook")
		pending, claimed := queueFor(t, q, sub, domain.WebhookStatusPending), queueFor(t, q, sub, domain.WebhookStatusPending)
		delivered, dead := queueFor(t, q, sub, domain.WebhookStatusDelivered), queueFor(t, q, sub, domain.WebhookStatusDead)
		ofOther, ofForeign := queueFor(t, q, other, domain.WebhookStatusPending), queueFor(t, q, foreign, domain.WebhookStatusPending)
		_, err := testDB.Pool.Exec(ctx, `UPDATE webhook_deliveries SET claim_token = 'node', lease_expires_at = now() + interval '1 minute' WHERE id = $1`, claimed)
		require.NoError(t, err)

		require.NoError(t, q.DeleteWebhookSubscription(ctx, scopedProject(projectID), sub.ID))

		assert.Equal(t, canceled, factsOf(t, pending))
		assert.Equal(t, canceled, factsOf(t, claimed), "a claimed delivery loses its claim, so a failed send cannot queue it again")
		assert.Equal(t, domain.WebhookStatusDelivered, factsOf(t, delivered).Status)
		assert.Equal(t, domain.WebhookStatusDead, factsOf(t, dead).Status)
		assert.Equal(t, due, factsOf(t, ofOther))
		assert.Equal(t, due, factsOf(t, ofForeign))

		got, err := q.ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{Limit: 10, PerHost: 10})
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{ofOther, ofForeign}, claimedIDs(got))
	})

	t.Run("EVT-088 the outcome of a send that was under way changes nothing", func(t *testing.T) {
		q := mustStore(t)
		mustClean(t, ctx)
		sub := subscribe(t, q, newID(), "https://a.example.com/hook")
		id := queueFor(t, q, sub, domain.WebhookStatusPending)
		claimed, err := q.ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{Limit: 1, PerHost: 1})
		require.NoError(t, err)
		require.Equal(t, []string{id}, claimedIDs(claimed))

		require.NoError(t, q.DeleteWebhookSubscription(ctx, scopedProject(sub.ProjectID), sub.ID))

		failed := claimed[0]
		failed.Attempts, failed.NextRetryAt = 1, new(time.Now().UTC())
		written, err := q.UpdateClaimedWebhookDeliveries(ctx, []*domain.WebhookDelivery{&failed})
		require.NoError(t, err)
		assert.Empty(t, written)
		assert.Equal(t, canceled, factsOf(t, id))
	})

	t.Run("EVT-088 a delete that rolls back cancels nothing", func(t *testing.T) {
		q := mustStore(t)
		mustClean(t, ctx)
		sub := subscribe(t, q, newID(), "https://a.example.com/hook")
		id := queueFor(t, q, sub, domain.WebhookStatusPending)

		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		require.NoError(t, store.New(tx).DeleteWebhookSubscription(ctx, scopedProject(sub.ProjectID), sub.ID))
		require.NoError(t, tx.Rollback(ctx))

		assert.Equal(t, due, factsOf(t, id))
	})

	t.Run("EVT-088 another project cannot cancel a delivery through the delete", func(t *testing.T) {
		q := mustStore(t)
		mustClean(t, ctx)
		sub := subscribe(t, q, newID(), "https://a.example.com/hook")
		id := queueFor(t, q, sub, domain.WebhookStatusPending)

		require.ErrorIs(t, q.DeleteWebhookSubscription(ctx, scopedProject(newID()), sub.ID), store.ErrWebhookSubscriptionNotFound)

		assert.Equal(t, due, factsOf(t, id))
	})

	t.Run("EVT-088 a finished delivery of a deleted subscription is not sent again", func(t *testing.T) {
		q := mustStore(t)
		mustClean(t, ctx)
		sub := subscribe(t, q, newID(), "https://a.example.com/hook")
		dead, delivered := queueFor(t, q, sub, domain.WebhookStatusDead), queueFor(t, q, sub, domain.WebhookStatusDelivered)
		scope := scopedProject(sub.ProjectID)
		require.NoError(t, q.DeleteWebhookSubscription(ctx, scope, sub.ID))

		_, err := q.RetryWebhookDeliveryScoped(ctx, scope, dead)
		require.ErrorIs(t, err, store.ErrWebhookDeliveryUnsubscribed)
		_, err = q.ReplayWebhookDeliveryScoped(ctx, scope, delivered)
		require.ErrorIs(t, err, store.ErrWebhookDeliveryUnsubscribed)

		deliveries, err := q.ListWebhookDeliveriesScoped(ctx, scope, domain.WebhookStatusPending, 10, nil)
		require.NoError(t, err)
		assert.Empty(t, deliveries)
	})
}

func TestCreateWebhookSubscription_ProjectLimit(t *testing.T) {
	ctx := context.Background()
	fill := func(t *testing.T, projectID string, n int) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO webhook_subscriptions (project_id, webhook_url, event_types, secret)
			SELECT $1, 'https://example.com/' || g, ARRAY['run.completed'], 's' FROM generate_series(1, $2::int) g`, projectID, n)
		require.NoError(t, err)
	}
	sub := func(projectID, path string, active bool) *domain.WebhookSubscription {
		return &domain.WebhookSubscription{
			ProjectID: projectID, WebhookURL: "https://example.com/new/" + path, EventTypes: []string{"run.completed"}, Secret: "s", Active: active,
		}
	}

	t.Run("a project has at most 100 active subscriptions", func(t *testing.T) {
		q := mustStore(t)
		mustClean(t, ctx)
		projectID := newID()
		fill(t, projectID, domain.MaxWebhookSubscriptionsPerProject-1)

		last := sub(projectID, "last", true)
		require.NoError(t, q.CreateWebhookSubscription(ctx, last))
		require.ErrorIs(t, q.CreateWebhookSubscription(ctx, sub(projectID, "over", true)), store.ErrWebhookProjectLimitExceeded)
		require.NoError(t, q.CreateWebhookSubscription(ctx, sub(projectID, "inactive", false)), "an inactive one takes no place")
		require.NoError(t, q.CreateWebhookSubscription(ctx, sub(newID(), "other", true)), "another project has its own places")

		require.NoError(t, q.DeleteWebhookSubscription(ctx, scopedProject(projectID), last.ID))
		require.NoError(t, q.CreateWebhookSubscription(ctx, sub(projectID, "again", true)), "a delete gives the place back")
	})

	t.Run("a subscription that becomes active again needs a place", func(t *testing.T) {
		q := mustStore(t)
		mustClean(t, ctx)
		projectID := newID()
		scope := scopedProject(projectID)
		fill(t, projectID, domain.MaxWebhookSubscriptionsPerProject-1)
		last, off := sub(projectID, "last", true), sub(projectID, "off", false)
		require.NoError(t, q.CreateWebhookSubscription(ctx, last))
		require.NoError(t, q.CreateWebhookSubscription(ctx, off))

		off.Active = true
		require.ErrorIs(t, q.UpdateWebhookSubscription(ctx, scope, off), store.ErrWebhookProjectLimitExceeded)
		last.EventTypes = []string{"run.failed"}
		require.NoError(t, q.UpdateWebhookSubscription(ctx, scope, last), "an active one has its place")

		last.Active = false
		require.NoError(t, q.UpdateWebhookSubscription(ctx, scope, last))
		require.NoError(t, q.UpdateWebhookSubscription(ctx, scope, off))
	})

	t.Run("creates that race for the last place leave one winner", func(t *testing.T) {
		q := mustStore(t)
		mustClean(t, ctx)
		projectID := newID()
		fill(t, projectID, domain.MaxWebhookSubscriptionsPerProject-1)

		errs := make([]error, 8)
		wg := tasks.New(t)
		for i := range errs {
			wg.Go(func() { errs[i] = q.CreateWebhookSubscription(ctx, sub(projectID, newID(), true)) })
		}
		wg.Wait()

		assert.Equal(t, 1, lo.CountBy(errs, func(err error) bool { return err == nil }))
		assert.Equal(t, len(errs)-1, lo.CountBy(errs, func(err error) bool { return errors.Is(err, store.ErrWebhookProjectLimitExceeded) }))
		count, err := q.CountWebhookSubscriptionsByProject(ctx, projectID)
		require.NoError(t, err)
		assert.Equal(t, domain.MaxWebhookSubscriptionsPerProject, count)
	})
}

func TestWebhookDelivery_LastResponseBody(t *testing.T) {
	ctx := context.Background()

	t.Run("EVT-107 the row keeps the last answer when a later attempt gets none", func(t *testing.T) {
		q := mustStore(t)
		mustClean(t, ctx)
		id := queueFor(t, q, subscribe(t, q, newID(), "https://a.example.com/hook"), domain.WebhookStatusPending)
		for _, answer := range []*string{new("busy"), nil} {
			claimed, err := q.ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{Limit: 1, PerHost: 1})
			require.NoError(t, err)
			require.Len(t, claimed, 1)
			claimed[0].LastResponseBody, claimed[0].NextRetryAt = answer, new(time.Now().UTC().Add(-time.Second))
			written, err := q.UpdateClaimedWebhookDeliveries(ctx, []*domain.WebhookDelivery{&claimed[0]})
			require.NoError(t, err)
			require.Equal(t, []string{id}, written)

			var kept string
			require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT last_response_body FROM webhook_deliveries WHERE id = $1`, id).Scan(&kept))
			assert.Equal(t, "busy", kept)
		}
	})
}
