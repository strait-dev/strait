//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

func TestDeliveryLag(t *testing.T) {
	ctx := context.Background()
	system := store.NewSystemScope("delivery_lag_test")
	mustClean(t, ctx)
	f := newLogDrainFixture(t, ctx)
	read := func() store.DeliveryLag {
		t.Helper()
		lag, err := f.q.ReadDeliveryLag(ctx, system)
		require.NoError(t, err)
		return lag
	}
	assert.Equal(t, store.DeliveryLag{}, read(), "EVT-239 nothing waits")

	exec := func(query string, args ...any) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, query, args...)
		require.NoError(t, err)
	}
	project := f.drain.ProjectID
	for _, due := range []string{"-20 minutes", "-5 minutes", "1 hour"} {
		exec(`INSERT INTO webhook_deliveries (webhook_url, project_id, status, next_retry_at) VALUES ('https://example.com', $1, 'pending', now() + $2::interval)`, project, due)
	}
	exec(`INSERT INTO webhook_deliveries (webhook_url, project_id, status, next_retry_at) VALUES ('https://example.com', $1, 'delivered', now() - interval '1 day')`, project)
	exec(`INSERT INTO notification_channels (id, project_id, channel_type, name, config) VALUES (uuidv7(), $1, 'webhook', 'lag', '\x00')`, project)
	exec(`INSERT INTO notification_deliveries (channel_id, project_id, event_type, status, next_retry_at)
		SELECT id, project_id, 'run.completed', 'pending', now() - interval '30 minutes' FROM notification_channels WHERE project_id = $1`, project)
	exec(`UPDATE log_drains SET created_at = now() - interval '1 day' WHERE project_id = $1`, project)
	f.feedRun(t, ctx, 1)
	exec(`UPDATE log_drain_feed SET created_at = now() - interval '40 minutes' WHERE project_id = $1`, project)

	lag := read()
	assert.InDelta(t, (20 * time.Minute).Seconds(), lag.Webhook.Seconds(), 30)
	assert.InDelta(t, (30 * time.Minute).Seconds(), lag.Notification.Seconds(), 30)
	assert.InDelta(t, (40 * time.Minute).Seconds(), lag.LogDrain.Seconds(), 30)
	assert.Zero(t, lag.Paused)

	// The endpoint of the drain failed a moment ago, so the drain waits for its next attempt and not for Strait.
	exec(`UPDATE log_drain_cursors SET last_attempt_at = now(), next_attempt_at = now() + interval '5 minutes' WHERE project_id = $1`, project)
	assert.Zero(t, read().LogDrain)

	paused, err := f.q.PauseDeliveries(ctx, "operator", "test")
	require.NoError(t, err)
	require.True(t, paused)
	t.Cleanup(func() { _, _ = f.q.ResumeDeliveries(context.Background()) })
	exec(`UPDATE delivery_pause SET paused_at = now() - interval '2 hours'`)
	lag = read()
	assert.InDelta(t, (2 * time.Hour).Seconds(), lag.Paused.Seconds(), 30)
	assert.Zero(t, lag.Webhook, "a pause is not a sink that is behind")
	assert.Zero(t, lag.Notification)
	assert.Zero(t, lag.LogDrain)
}
