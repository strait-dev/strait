//go:build integration

package store_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// A send by prefix never reaches a key of the server, whatever the prefix: an
// event there would end the wait of a run for its child before the child ended.
func TestSendPrefixEventsLeavesServerKeys(t *testing.T) {
	t.Run("EVT-355 a send by prefix never reaches a key of the server", func(t *testing.T) {
		k := newRunKinds(t)
		ctx := t.Context()
		now := time.Now()
		parent := k.insert(t, "job", "", time.Minute, domain.RunStateWaiting)[domain.RunStateWaiting]
		other := k.insert(t, "job", "", time.Minute, domain.RunStateWaiting)[domain.RunStateWaiting]
		child := k.insert(t, "job", parent, time.Minute, domain.RunStateRunning)[domain.RunStateRunning]
		mustCreateJobRunEventTrigger(t, ctx, k.q, k.project, parent, "waiting", domain.SpawnAwaitEventKeyPrefix+child, now, nil, nil)
		mustCreateJobRunEventTrigger(t, ctx, k.q, k.project, other, "waiting", "spawn-order", now, nil, nil)

		for _, prefix := range []string{"spawn", "spawn-await", ""} {
			sent, err := k.q.SendPrefixEvents(ctx, k.scope, prefix, &domain.KeyEvent{
				Reach: domain.EventReach{AnyEnvironment: true, Jobs: true}, SentBy: "test",
			})
			require.NoError(t, err, prefix)
			want := int64(1)
			if prefix == "spawn-await" {
				want = 0
			}
			assert.Equal(t, want, sent, prefix)
		}
		var server int
		require.NoError(t, k.Pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE project_id = $1 AND starts_with(event_key, $2)`,
			k.project, domain.SpawnAwaitEventKeyPrefix).Scan(&server))
		assert.Zero(t, server)
	})
}
