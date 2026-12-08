//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEVT249_SinkStateDoesNotCrossProjects(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)

	projA := testutil.ID("sink-scope-a-" + newID())
	projB := testutil.ID("sink-scope-b-" + newID())

	drainB := &domain.LogDrain{
		ID: newID(), ProjectID: projB, Name: "drain-b", DrainType: "http",
		EndpointURL: "https://example.com/b", AuthType: "none", LevelFilter: []string{}, Enabled: true,
	}
	require.NoError(t, st.CreateLogDrain(ctx, drainB))
	chB := &domain.NotificationChannel{
		ProjectID: projB, ChannelType: domain.ChannelTypeWebhook, Name: "channel-b",
		Config: []byte(`{"url":"https://example.com/hooks/b"}`), Enabled: true,
	}
	require.NoError(t, st.CreateNotificationChannel(ctx, chB))
	subB := &domain.WebhookSubscription{
		ProjectID: projB, WebhookURL: "https://example.com/sub-b", EventTypes: []string{"run.completed"},
		Secret: "secret", Active: true,
	}
	require.NoError(t, st.CreateWebhookSubscription(ctx, subB))

	jobB := mustCreateJob(t, ctx, st, projB)
	runB := baseRun(jobB, newID())
	require.NoError(t, st.CreateRun(ctx, runB))
	deliveryB := &domain.WebhookDelivery{
		RunID: runB.ID, JobID: jobB.ID, WebhookURL: "https://example.com/b",
		Status: domain.WebhookStatusPending, MaxAttempts: 3,
	}
	require.NoError(t, st.CreateWebhookDelivery(ctx, deliveryB))

	t.Run("EVT-249 drains of another project are not listed, read, changed, or removed", func(t *testing.T) {
		list, err := st.ListLogDrainsScoped(ctx, scopedProject(projA))
		require.NoError(t, err)
		assert.Empty(t, list)

		_, err = st.GetLogDrainScoped(ctx, scopedProject(projA), drainB.ID)
		assert.True(t, errors.Is(err, store.ErrLogDrainNotFound))
		assert.True(t, errors.Is(st.UpdateLogDrain(ctx, drainB.ID, projA, map[string]any{"name": "hijacked"}), store.ErrLogDrainNotFound))
		assert.True(t, errors.Is(st.DeleteLogDrain(ctx, drainB.ID, projA), store.ErrLogDrainNotFound))

		got, err := st.GetLogDrainScoped(ctx, scopedProject(projB), drainB.ID)
		require.NoError(t, err)
		assert.Equal(t, "drain-b", got.Name, "the owner's drain is untouched")
	})

	t.Run("EVT-249 channels of another project are not listed, read, changed, or removed", func(t *testing.T) {
		list, err := st.ListNotificationChannelsScoped(ctx, scopedProject(projA))
		require.NoError(t, err)
		assert.Empty(t, list)
		enabled, err := st.ListEnabledNotificationChannels(ctx, projA)
		require.NoError(t, err)
		assert.Empty(t, enabled)

		_, err = st.GetNotificationChannel(ctx, chB.ID, projA)
		assert.True(t, errors.Is(err, store.ErrNotificationChannelNotFound))
		assert.True(t, errors.Is(st.DeleteNotificationChannel(ctx, chB.ID, projA), store.ErrNotificationChannelNotFound))

		got, err := st.GetNotificationChannel(ctx, chB.ID, projB)
		require.NoError(t, err)
		assert.Equal(t, "channel-b", got.Name)
	})

	t.Run("EVT-249 subscriptions of another project are not listed", func(t *testing.T) {
		list, err := st.ListWebhookSubscriptions(ctx, projA)
		require.NoError(t, err)
		assert.Empty(t, list)

		own, err := st.ListWebhookSubscriptions(ctx, projB)
		require.NoError(t, err)
		require.Len(t, own, 1)
		assert.Equal(t, subB.ID, own[0].ID)
	})

	t.Run("EVT-249 deliveries of another project are not listed or read", func(t *testing.T) {
		list, err := st.ListWebhookDeliveriesScoped(ctx, scopedProject(projA), "", 50, nil)
		require.NoError(t, err)
		assert.Empty(t, list)

		got, err := st.GetWebhookDeliveryScoped(ctx, scopedProject(projA), deliveryB.ID)
		assert.Nil(t, got)
		assert.Error(t, err)

		own, err := st.GetWebhookDeliveryScoped(ctx, scopedProject(projB), deliveryB.ID)
		require.NoError(t, err)
		assert.Equal(t, deliveryB.ID, own.ID)
	})

	t.Run("EVT-189 a drain created for a project exists only under that project", func(t *testing.T) {
		drainA := &domain.LogDrain{
			ID: newID(), ProjectID: projA, Name: "drain-a", DrainType: "http",
			EndpointURL: "https://example.com/a", AuthType: "none", LevelFilter: []string{}, Enabled: true,
		}
		require.NoError(t, st.CreateLogDrain(ctx, drainA))

		listA, err := st.ListLogDrainsScoped(ctx, scopedProject(projA))
		require.NoError(t, err)
		require.Len(t, listA, 1)
		assert.Equal(t, drainA.ID, listA[0].ID)

		listB, err := st.ListLogDrainsScoped(ctx, scopedProject(projB))
		require.NoError(t, err)
		require.Len(t, listB, 1)
		assert.Equal(t, drainB.ID, listB[0].ID, "creating in one project adds no row to the other")
	})
}
