//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// attemptClaim is the claim generation the open attempt of the run was taken under.
func attemptClaim(t *testing.T, ctx context.Context, runID string) int64 {
	t.Helper()
	var claim int64
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT claim_generation FROM run_attempts WHERE run_id = $1 AND outcome IS NULL`, runID).Scan(&claim))
	return claim
}

func TestLoneHeartbeat(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	t.Run("RUNS-092 a beat of one run moves the heartbeat of its open attempt", func(t *testing.T) {
		mustClean(t, ctx)
		run, _ := batchRun(t, ctx, q, testutil.ID("project-lone-beat"))
		claim := attemptClaim(t, ctx, run.ID)
		before := heartbeatOf(t, ctx, run.ID)

		require.NoError(t, q.UpdateHeartbeat(store.WithRunClaim(ctx, run.ID, claim), run.ID))

		after := heartbeatOf(t, ctx, run.ID)
		require.NotNil(t, after)
		assert.True(t, before == nil || after.After(*before))
	})

	t.Run("RUNS-092 a beat from a claim the run left is refused and writes nothing", func(t *testing.T) {
		mustClean(t, ctx)
		run, _ := batchRun(t, ctx, q, testutil.ID("project-lone-beat-stale"))
		claim := attemptClaim(t, ctx, run.ID)
		before := heartbeatOf(t, ctx, run.ID)

		err := q.UpdateHeartbeat(store.WithRunClaim(ctx, run.ID, claim+1), run.ID)

		require.ErrorIs(t, err, store.ErrRunConflict)
		assert.Equal(t, before, heartbeatOf(t, ctx, run.ID))
	})

	t.Run("RUNS-092 a beat that waits out the move that closes its attempt writes nothing", func(t *testing.T) {
		mustClean(t, ctx)
		run, _ := batchRun(t, ctx, q, testutil.ID("project-lone-beat-closed"))
		before := heartbeatOf(t, ctx, run.ID)
		holder := holdRow(t, ctx, attemptRow, run.ID)
		_, err := holder.Exec(ctx, `UPDATE run_attempts SET outcome = 'succeeded' WHERE run_id = $1`, run.ID)
		require.NoError(t, err)

		blockedWrite(t, ctx, holder, func() error { return q.UpdateHeartbeat(ctx, run.ID) }, func() {})

		assert.Equal(t, before, heartbeatOf(t, ctx, run.ID))
	})
}
