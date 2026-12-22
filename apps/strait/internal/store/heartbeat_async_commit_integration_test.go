//go:build integration

package store_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func heartbeatAt(t *testing.T, ctx context.Context, db *testutil.AsyncCrashDB, runID string) time.Time {
	t.Helper()
	var at time.Time
	require.NoError(t, db.Pool.QueryRow(ctx,
		`SELECT heartbeat_at FROM run_attempts WHERE run_id = $1 AND outcome IS NULL`, runID).Scan(&at))
	return at
}

// TestHeartbeatAsyncCommitCrash proves what a database crash may lose and what it may not. A
// heartbeat commits without waiting for its WAL to reach disk, so the last beats before a crash
// can be lost, and that is safe because the lease is measured in tens of seconds and the next
// beat refreshes it. Nothing else a run is made of may be lost.
func TestHeartbeatAsyncCommitCrash(t *testing.T) {
	ctx := context.Background()
	crashDB := testutil.StartAsyncCrashDB(t, ctx, "../../migrations")
	q := store.New(crashDB.Pool)
	q.SetSealer(testSealer(t))

	// Both runs live in the one database so the container starts once.
	t.Run("PGTUNE-010 a heartbeat written just before a database crash is lost and the run it beat for is intact", func(t *testing.T) {
		// One run takes the single-run heartbeat statement and two take the batch one.
		for _, count := range []int{1, 2} {
			ids := make([]string, count)
			before := make([]time.Time, count)
			for i := range ids {
				run := executingRun(t, ctx, q, testutil.ID(fmt.Sprintf("project-pgtune-010-%d-%d", count, i)))
				ids[i] = run.ID
				_, err := crashDB.Pool.Exec(ctx,
					`UPDATE run_attempts SET heartbeat_at = now() - interval '1 minute' WHERE run_id = $1 AND outcome IS NULL`, run.ID)
				require.NoError(t, err)
				before[i] = heartbeatAt(t, ctx, crashDB, run.ID)
			}

			require.NoError(t, q.BatchUpdateHeartbeat(ctx, ids))
			for i, id := range ids {
				require.True(t, heartbeatAt(t, ctx, crashDB, id).After(before[i]), "the beat is visible while the server is up")
			}

			crashDB.Crash(t, ctx)
			q = store.New(crashDB.Pool)
			q.SetSealer(testSealer(t))

			for i, id := range ids {
				got, err := q.GetRun(ctx, id)
				require.NoError(t, err)
				assert.Equal(t, domain.RunStateRunning, got.Status, "the run row, committed before the beat, survives")
				assert.Equal(t, before[i], heartbeatAt(t, ctx, crashDB, id),
					"the beat that had not reached disk is gone, so the lease reads as it did before it (%d runs)", count)
			}
		}
	})

	t.Run("PGTUNE-011 a state change committed after a heartbeat survives a database crash and keeps the beat before it", func(t *testing.T) {
		run := executingRun(t, ctx, q, testutil.ID("project-pgtune-011"))
		_, err := crashDB.Pool.Exec(ctx,
			`UPDATE run_attempts SET heartbeat_at = now() - interval '1 minute' WHERE run_id = $1 AND outcome IS NULL`, run.ID)
		require.NoError(t, err)
		before := heartbeatAt(t, ctx, crashDB, run.ID)

		require.NoError(t, q.BatchUpdateHeartbeat(ctx, []string{run.ID}))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
			map[string]any{"finished_at": time.Now(), "result": []byte(`{"ok":true}`)}))

		crashDB.Crash(t, ctx)
		q = store.New(crashDB.Pool)
		q.SetSealer(testSealer(t))

		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCompleted, got.Status, "a committed state change is never lost")
		assert.JSONEq(t, `{"ok":true}`, string(got.Result))

		var attempts int
		require.NoError(t, crashDB.Pool.QueryRow(ctx,
			`SELECT count(*) FROM run_attempts WHERE run_id = $1 AND heartbeat_at > $2`, run.ID, before).Scan(&attempts))
		assert.Equal(t, 1, attempts, "WAL is flushed in order, so the commit after the beat carries the beat to disk")
	})
}

// TestHeartbeatKeepsCallerCommitSynchronous proves the asynchronous commit of a heartbeat stays
// inside the heartbeat: a transaction that beats a run and also writes state commits
// synchronously, because a lost state change is never acceptable.
func TestHeartbeatKeepsCallerCommitSynchronous(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	t.Run("PGTUNE-012 a heartbeat inside a caller transaction leaves the transaction synchronous", func(t *testing.T) {
		run := executingRun(t, ctx, q, testutil.ID("project-pgtune-012"))

		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()

		require.NoError(t, store.New(tx).BatchUpdateHeartbeat(ctx, []string{run.ID}))
		var inTx string
		require.NoError(t, tx.QueryRow(ctx, `SHOW synchronous_commit`).Scan(&inTx))
		require.NoError(t, tx.Commit(ctx))
		assert.Equal(t, "on", inTx, "the beat did not change the setting of the transaction it ran in")
	})

	t.Run("PGTUNE-013 a heartbeat on the pool runs on its own transaction and leaves the session synchronous", func(t *testing.T) {
		run := executingRun(t, ctx, q, testutil.ID("project-pgtune-013"))
		require.NoError(t, q.BatchUpdateHeartbeat(ctx, []string{run.ID}))

		var after string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SHOW synchronous_commit`).Scan(&after))
		assert.Equal(t, "on", after, "the setting was local to the beat's transaction")
	})
}
