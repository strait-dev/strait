//go:build integration

package store_test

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

// An audit entry and a webhook delivery are read through the project of the caller. A row of another
// project is not found, with the error of an id that has no row, and a missing scope reads nothing.
func TestScopedAuditAndDeliveryReadsHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())

	event := &domain.AuditEvent{
		ProjectID: owner.ProjectID(), ActorID: "user-a", ActorType: "user", Action: "job.create",
		ResourceType: "job", ResourceID: newID(), Details: json.RawMessage(`{}`),
	}
	require.NoError(t, q.AppendAuditEvents(ctx, event))

	job := baseJob(newID(), owner.ProjectID())
	require.NoError(t, q.CreateJob(ctx, job))
	run := mustCreateRun(t, ctx, q, job)
	delivery := &domain.WebhookDelivery{
		RunID: run.ID, JobID: job.ID, ProjectID: owner.ProjectID(), WebhookURL: "https://example.com/hook",
		Status: domain.WebhookStatusPending, MaxAttempts: 3,
	}
	require.NoError(t, q.CreateWebhookDelivery(ctx, delivery))

	t.Run("DB-001 the owner reads its audit entry and delivery", func(t *testing.T) {
		gotEvent, err := q.GetAuditEventScoped(ctx, owner, event.ID)
		require.NoError(t, err)
		assert.Equal(t, event.ID, gotEvent.ID)
		gotDelivery, err := q.GetWebhookDeliveryScoped(ctx, owner, delivery.ID)
		require.NoError(t, err)
		assert.Equal(t, delivery.ID, gotDelivery.ID)
	})

	t.Run("DB-002 another project gets the answer of an unknown id", func(t *testing.T) {
		_, foreignEvent := q.GetAuditEventScoped(ctx, other, event.ID)
		_, unknownEvent := q.GetAuditEventScoped(ctx, other, testutil.ID("ev-unknown"))
		require.ErrorIs(t, foreignEvent, store.ErrAuditEventNotFound)
		require.ErrorIs(t, unknownEvent, store.ErrAuditEventNotFound)
		assert.Equal(t, unknownEvent.Error(), foreignEvent.Error())

		_, foreignDelivery := q.GetWebhookDeliveryScoped(ctx, other, delivery.ID)
		_, unknownDelivery := q.GetWebhookDeliveryScoped(ctx, other, newID())
		require.ErrorIs(t, foreignDelivery, store.ErrWebhookDeliveryNotFound)
		require.ErrorIs(t, unknownDelivery, store.ErrWebhookDeliveryNotFound)
		assert.Equal(t, unknownDelivery.Error(), foreignDelivery.Error())
	})

	t.Run("DB-004 another project lists none of the deliveries", func(t *testing.T) {
		own, err := q.ListWebhookDeliveriesScoped(ctx, owner, "", 10, nil)
		require.NoError(t, err)
		require.Len(t, own, 1)
		foreign, err := q.ListWebhookDeliveriesScoped(ctx, other, "", 10, nil)
		require.NoError(t, err)
		assert.Empty(t, foreign)
	})

	t.Run("DB-013 no scope is refused", func(t *testing.T) {
		_, err := q.GetAuditEventScoped(ctx, store.ProjectScope{}, event.ID)
		require.ErrorIs(t, err, store.ErrMissingScope)
		_, err = q.GetWebhookDeliveryScoped(ctx, store.ProjectScope{}, delivery.ID)
		require.ErrorIs(t, err, store.ErrMissingScope)
		_, err = q.ListWebhookDeliveriesScoped(ctx, store.ProjectScope{}, "", 10, nil)
		require.ErrorIs(t, err, store.ErrMissingScope)
	})
}
