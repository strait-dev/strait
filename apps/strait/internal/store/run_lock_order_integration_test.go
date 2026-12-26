//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// lockedElsewhere reports whether another transaction holds the row query locks.
func lockedElsewhere(t *testing.T, ctx context.Context, query, id string) bool {
	t.Helper()
	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, query+" FOR NO KEY UPDATE NOWAIT", id)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
		return true
	}
	require.NoError(t, err)
	return false
}

const (
	attemptRow = `SELECT 1 FROM run_attempts WHERE run_id = $1`
	runRow     = `SELECT 1 FROM runs WHERE id = $1`
)

func holdRow(t *testing.T, ctx context.Context, query, id string) pgx.Tx {
	t.Helper()
	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	_, err = tx.Exec(ctx, query+" FOR NO KEY UPDATE", id)
	require.NoError(t, err)
	return tx
}

func waitForLockWait(t *testing.T, ctx context.Context) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting bool
		err := testDB.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waiting)
		return err == nil && waiting
	}, 10*time.Second, 10*time.Millisecond)
}

// blockedWrite runs write while holder keeps a row it needs, calls inspect once it waits, then
// lets it finish.
func blockedWrite(t *testing.T, ctx context.Context, holder pgx.Tx, write func() error, inspect func()) {
	t.Helper()
	wg := tasks.New(t)
	var err error
	wg.Go(func() { err = write() })
	waitForLockWait(t, ctx)
	inspect()
	require.NoError(t, holder.Commit(ctx))
	wg.Wait()
	require.NoError(t, err)
}

// heapOrderStore reads through plans without index scans. A writer that leaves its lock order to
// the plan takes rows as they sit on disk.
func heapOrderStore(t *testing.T, ctx context.Context) *store.Queries {
	t.Helper()
	config, err := pgxpool.ParseConfig(testDB.ConnStr)
	require.NoError(t, err)
	for _, setting := range []string{"enable_indexscan", "enable_bitmapscan", "enable_indexonlyscan", "enable_nestloop", "enable_mergejoin"} {
		config.ConnConfig.RuntimeParams[setting] = "off"
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return store.New(pool)
}

// reversedRuns returns two running runs, lowest id first, whose attempts sit on disk in the
// opposite order, so a writer that follows the heap takes them the wrong way round.
func reversedRuns(t *testing.T, ctx context.Context, q *store.Queries) (low, high *domain.JobRun, lowClaim, highClaim int64) {
	t.Helper()
	project := testutil.ID("project-lock-order")
	low, lowClaim = batchRun(t, ctx, q, project)
	high, highClaim = batchRun(t, ctx, q, project)
	require.Less(t, low.ID, high.ID)
	require.NoError(t, q.UpdateHeartbeat(ctx, low.ID))
	return low, high, lowClaim, highClaim
}

func heartbeatOf(t *testing.T, ctx context.Context, runID string) *time.Time {
	t.Helper()
	var beat *time.Time
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT heartbeat_at FROM run_attempts WHERE run_id = $1`, runID).Scan(&beat))
	return beat
}

func silentRequeue(t *testing.T, ctx context.Context, run *domain.JobRun, claim int64) store.RunMove {
	t.Helper()
	return store.RunMove{
		RunID: run.ID, From: domain.RunStateRunning, To: domain.RunStateQueued, Claim: claim,
		Silence: &store.RunSilence{LastBeat: heartbeatOf(t, ctx, run.ID)},
		Fields:  store.RunFields{Attempt: store.WriteValue(2)},
	}
}

func moveAll(ctx context.Context, q *store.Queries, moves ...store.RunMove) func() error {
	return func() error {
		results, err := q.MoveRuns(ctx, moves)
		return errors.Join(append(results, err)...)
	}
}

func TestRunLockOrder(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	heap := heapOrderStore(t, ctx)
	writers := []struct {
		name  string
		write func(t *testing.T, low, high *domain.JobRun, lowClaim, highClaim int64) func() error
	}{
		{name: "a completion batch", write: func(_ *testing.T, low, high *domain.JobRun, lowClaim, highClaim int64) func() error {
			return moveAll(ctx, heap, completion(high, highClaim), completion(low, lowClaim))
		}},
		{name: "a reaper batch", write: func(t *testing.T, low, high *domain.JobRun, lowClaim, highClaim int64) func() error {
			t.Helper()
			return moveAll(ctx, heap, silentRequeue(t, ctx, high, highClaim), silentRequeue(t, ctx, low, lowClaim))
		}},
		{name: "a heartbeat batch", write: func(_ *testing.T, low, high *domain.JobRun, _, _ int64) func() error {
			return func() error { return heap.BatchUpdateHeartbeat(ctx, []string{high.ID, low.ID}) }
		}},
		{name: "a bulk cancel", write: func(_ *testing.T, low, high *domain.JobRun, _, _ int64) func() error {
			return func() error {
				_, err := heap.BulkCancelRuns(ctx, []string{high.ID, low.ID}, time.Now(), "stop")
				return err
			}
		}},
	}
	for _, writer := range writers {
		t.Run("RUNS-092 "+writer.name+" takes attempts in run id order", func(t *testing.T) {
			mustClean(t, ctx)
			low, high, lowClaim, highClaim := reversedRuns(t, ctx, q)
			write := writer.write(t, low, high, lowClaim, highClaim)
			holder := holdRow(t, ctx, attemptRow, high.ID)

			blockedWrite(t, ctx, holder, write, func() {
				assert.True(t, lockedElsewhere(t, ctx, attemptRow, low.ID), "the lower attempt is taken first")
			})
		})
	}

	t.Run("RUNS-268 the silence fence takes the run before its attempt", func(t *testing.T) {
		silent := map[string]func(t *testing.T, run *domain.JobRun, claim int64) func() error{
			"batch": func(t *testing.T, run *domain.JobRun, claim int64) func() error {
				t.Helper()
				return moveAll(ctx, q, silentRequeue(t, ctx, run, claim))
			},
			"single": func(t *testing.T, run *domain.JobRun, _ int64) func() error {
				t.Helper()
				since := store.WithRunSilentSince(ctx, run.ID, heartbeatOf(t, ctx, run.ID))
				return func() error {
					return q.UpdateRunStatus(since, run.ID, domain.RunStateRunning, domain.RunStateQueued, map[string]any{"attempt": 2})
				}
			},
		}
		for _, name := range lo.Keys(silent) {
			t.Run(name, func(t *testing.T) {
				mustClean(t, ctx)
				run, claim := batchRun(t, ctx, q, testutil.ID("project-silence-order"))
				write := silent[name](t, run, claim)
				holder := holdRow(t, ctx, runRow, run.ID)

				blockedWrite(t, ctx, holder, write, func() {
					assert.False(t, lockedElsewhere(t, ctx, attemptRow, run.ID), "the attempt waits for the run")
				})
			})
		}
	})

	t.Run("RUNS-268 a heartbeat that commits while the reaper batch waits keeps the run", func(t *testing.T) {
		mustClean(t, ctx)
		run, claim := batchRun(t, ctx, q, testutil.ID("project-silence-beat"))
		move := silentRequeue(t, ctx, run, claim)
		holder, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = holder.Rollback(context.Background()) })
		_, err = holder.Exec(ctx, `UPDATE run_attempts SET heartbeat_at = heartbeat_at + interval '1 second' WHERE run_id = $1`, run.ID)
		require.NoError(t, err)

		var results []error
		blockedWrite(t, ctx, holder, func() error {
			var batchErr error
			results, batchErr = q.MoveRuns(ctx, []store.RunMove{move})
			return batchErr
		}, func() {})

		require.Len(t, results, 1)
		require.ErrorIs(t, results[0], store.ErrRunConflict)
		assert.Equal(t, domain.RunStateRunning, runState(t, ctx, q, run.ID))
	})

	t.Run("RUNS-092 a completion that waits out a heartbeat still closes the attempt", func(t *testing.T) {
		mustClean(t, ctx)
		run, claim := batchRun(t, ctx, q, testutil.ID("project-completion-beat"))
		holder, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = holder.Rollback(context.Background()) })
		_, err = holder.Exec(ctx, `UPDATE run_attempts SET heartbeat_at = heartbeat_at + interval '1 second' WHERE run_id = $1`, run.ID)
		require.NoError(t, err)

		blockedWrite(t, ctx, holder, moveAll(ctx, q, completion(run, claim)), func() {})

		var outcome *string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT outcome FROM run_attempts WHERE run_id = $1`, run.ID).Scan(&outcome))
		require.NotNil(t, outcome)
		assert.Equal(t, "succeeded", *outcome)
		assert.Equal(t, domain.RunStateCompleted, runState(t, ctx, q, run.ID))
	})
}
