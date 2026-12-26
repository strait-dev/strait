//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// The drain pages by feed row and then by event id, never by a timestamp, so
// events and runs that share one are neither skipped nor repeated at a batch edge.
func TestLogDrainBatchesWithOneTimestamp(t *testing.T) {
	ctx := context.Background()

	t.Run("EVT-200 events and runs with one timestamp are neither skipped nor repeated across batches", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		var want []string
		for range 5 {
			run := f.feedRun(t, ctx, 3)
			ids, err := testDB.Pool.Query(ctx, `SELECT id::text FROM run_events WHERE run_id = $1 ORDER BY id`, run.ID)
			require.NoError(t, err)
			for ids.Next() {
				var id string
				require.NoError(t, ids.Scan(&id))
				want = append(want, id)
			}
			require.NoError(t, ids.Err())
		}
		_, err := testDB.Pool.Exec(ctx, `UPDATE run_events SET created_at = '2026-03-15T10:00:00Z'`)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `UPDATE log_drain_feed SET created_at = now()`)
		require.NoError(t, err)

		var got []string
		for range 10 {
			claims := f.claim(t, ctx, 2)
			if len(claims) == 0 {
				break
			}
			batch := f.batch(t, ctx, claims[0])
			// A read cut inside a run returns the same prefix every time.
			again, err := f.q.ListLogDrainBatch(ctx, logDrainTestScope, claims[0], 4)
			require.NoError(t, err)
			first, err := f.q.ListLogDrainBatch(ctx, logDrainTestScope, claims[0], 4)
			require.NoError(t, err)
			assert.Equal(t, first, again)
			got = append(got, lo.Map(batch, func(e domain.LogDrainEvent, _ int) string { return e.Event.ID })...)
			_, err = f.q.AdvanceLogDrain(ctx, claims[0], claims[0].UpTo, 0, domain.LogDrainAnswer{})
			require.NoError(t, err)
		}
		assert.Equal(t, want, got, "an event was skipped or repeated, or left its run's order")
	})
}
