//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
)

// TestDeliveryTakenOverByAnotherNode kills the only node that delivers, before and after it sent a
// webhook, and leaves it down. Whatever arrives after the kill comes from the other node.
func TestDeliveryTakenOverByAnotherNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()

	s := Start(t, Config{Processes: DefaultProcesses(), Endpoint: EndpointConfig{Dedupe: true}})
	owner, survivor := s.Process("engine-1"), s.Process("engine-2")
	sinks := s.NewDeliverySinks()
	targets, err := s.AddDeliveryTargets(ctx, sinks)
	require.NoError(t, err)

	// takenOver queues one delivery while only the owner runs, lets the owner die at point, and
	// returns what the customer received before the kill and in all.
	takenOver := func(t *testing.T, point crashpoint.Point) (before, all []SinkHit) {
		t.Helper()
		require.NoError(t, survivor.Pause())
		owner.SetEnv(crashpoint.EnvVar, string(point))
		require.NoError(t, owner.Restart(ctx))
		owner.UnsetEnv(crashpoint.EnvVar)

		var id string
		require.NoError(t, s.DB.QueryRow(ctx, `
			INSERT INTO webhook_deliveries (project_id, subscription_id, webhook_url, status, max_attempts, next_retry_at, payload)
			VALUES ($1, $2, $3, 'pending', 5, now(), '{"type":"run.completed"}') RETURNING id::text`,
			s.ProjectID(), targets.SubscriptionID, sinks.URL(SinkWebhook)).Scan(&id))
		hits := func() []SinkHit {
			return lo.Filter(sinks.Hits(SinkWebhook), func(h SinkHit, _ int) bool { return h.Key == id })
		}

		wctx, wcancel := context.WithTimeout(ctx, time.Minute)
		defer wcancel()
		require.NoError(t, waitExit(wctx, owner))
		require.True(t, owner.SelfKilled(), "engine-1 exited without its kill point")
		before = hits()
		// The lease the dead node holds ends now and not in two minutes. TestDeliveryKills waits it out.
		tag, err := s.DB.Exec(ctx, `UPDATE webhook_deliveries SET lease_expires_at = now() WHERE id = $1 AND claim_token IS NOT NULL`, id)
		require.NoError(t, err)
		require.EqualValues(t, 1, tag.RowsAffected(), "the dead node held no claim")

		require.NoError(t, survivor.Resume())
		delivered, _, err := pollUntil(ctx, time.Minute, func(ctx context.Context) (delivered bool, err error) {
			err = s.DB.QueryRow(ctx, `SELECT status = 'delivered' FROM webhook_deliveries WHERE id = $1`, id).Scan(&delivered)
			return delivered, err
		}, func(delivered bool) bool { return delivered })
		require.NoError(t, err)
		require.True(t, delivered, "the other node did not deliver %s", id)
		require.False(t, owner.Running())
		return before, hits()
	}

	t.Run("EVT-050 another node sends a delivery whose node died before the send", func(t *testing.T) {
		before, all := takenOver(t, crashpoint.WebhookAfterClaim)
		assert.Empty(t, before)
		assert.Len(t, all, 1)
	})

	t.Run("EVT-050 another node repeats a delivery whose node died after the send, with the same replay key", func(t *testing.T) {
		before, all := takenOver(t, crashpoint.WebhookAfterSend)
		require.Len(t, before, 1)
		require.Len(t, all, 2)
		assert.NotEmpty(t, all[0].ReplayKey)
		assert.Equal(t, all[0].ReplayKey, all[1].ReplayKey)
	})
}
