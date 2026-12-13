//go:build integration

package queue_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

type updateCounts struct{ updates, hot int64 }

// tableUpdates reads a table's update counters after flushing the statistics of
// conn, the session that made the updates.
func tableUpdates(t *testing.T, ctx context.Context, conn *pgxpool.Conn, table string) updateCounts {
	t.Helper()
	_, err := conn.Exec(ctx, `SELECT pg_stat_force_next_flush()`)
	require.NoError(t, err)
	var counts updateCounts
	require.NoError(t, conn.QueryRow(ctx,
		`SELECT n_tup_upd, n_tup_hot_upd FROM pg_stat_user_tables WHERE relname = $1`,
		table).Scan(&counts.updates, &counts.hot))
	return counts
}

// claimedAttempts empties the tables and claims count runs, so their attempts
// sit on pages no update has touched.
func claimedAttempts(t *testing.T, ctx context.Context, count int) []domain.JobRun {
	t.Helper()
	require.NoError(t, testDB.CleanTables(ctx))
	projectID := testutil.ID("heartbeat-hot-project")
	job := testutil.MustCreateJob(t, ctx, store.New(testDB.Pool), &testutil.JobOpts{ProjectID: &projectID})
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), queue.PgQueConfig{
		TickInterval: 10 * time.Millisecond, ConsumerName: "heartbeat-hot-" + newID(), ReceiveWindow: count,
	})
	for range count {
		require.NoError(t, q.Enqueue(ctx, &domain.JobRun{
			ID: newID(), JobID: job.ID, ProjectID: projectID, Payload: json.RawMessage(`{"order":"ord_0123456789"}`),
		}))
	}
	require.NoError(t, q.ForceTick(ctx, "http"))
	runs := make([]domain.JobRun, 0, count)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		claimed, err := q.DequeueN(ctx, count-len(runs))
		require.NoError(c, err)
		runs = append(runs, claimed...)
		require.Len(c, runs, count)
	}, 10*time.Second, 10*time.Millisecond)
	return runs
}

// DB-056: the run tables leave room on each page for the next version of a row,
// and no index covers the column a heartbeat writes. run_attempts leaves room for
// every row on a fresh page, so the first heartbeat is a HOT update that writes no
// index entry without waiting for the page to be pruned, which another session's
// open transaction can hold back.
func TestDB056HeartbeatsAreHOTUpdates(t *testing.T) {
	ctx := context.Background()
	const running = 300

	t.Run("DB-056 fill factors", func(t *testing.T) {
		for table, fillfactor := range map[string]string{
			"runs": "fillfactor=50", "run_slots": "fillfactor=80", "run_events": "fillfactor=80",
			"run_attempts": "fillfactor=45",
		} {
			var options []string
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT reloptions FROM pg_class WHERE oid = $1::regclass`, table).Scan(&options))
			assert.Subset(t, options, []string{fillfactor, "autovacuum_vacuum_scale_factor=0.02"}, table)
		}
	})

	t.Run("DB-056 a claim is a HOT update of its run", func(t *testing.T) {
		// The sessions of earlier tests report their updates when they end, not in the middle of this one.
		testDB.Pool.Reset()
		time.Sleep(time.Second)
		conn, err := testDB.Pool.Acquire(ctx)
		require.NoError(t, err)
		defer conn.Release()

		before := tableUpdates(t, ctx, conn, "runs")
		claimedAttempts(t, ctx, running)

		// The sessions that claimed report their counters up to ten seconds after they go idle.
		after := tableUpdates(t, ctx, conn, "runs")
		for deadline := time.Now().Add(20 * time.Second); after.updates-before.updates < running && time.Now().Before(deadline); {
			time.Sleep(200 * time.Millisecond)
			after = tableUpdates(t, ctx, conn, "runs")
		}
		require.EqualValues(t, running, after.updates-before.updates, "a claim updates its run once")
		assert.EqualValues(t, running, after.hot-before.hot,
			"a claim changes no indexed column, so it writes no index entry")
	})

	t.Run("DB-056 the first heartbeat of an attempt is HOT and writes no slot", func(t *testing.T) {
		runs := claimedAttempts(t, ctx, running)
		ids := make([]string, len(runs))
		for i, run := range runs {
			ids[i] = run.ID
		}
		conn, err := testDB.Pool.Acquire(ctx)
		require.NoError(t, err)
		defer conn.Release()

		attemptsBefore := tableUpdates(t, ctx, conn, "run_attempts")
		slotsBefore := tableUpdates(t, ctx, conn, "run_slots")
		require.NoError(t, store.New(conn).BatchUpdateHeartbeat(ctx, ids))
		attempts := tableUpdates(t, ctx, conn, "run_attempts")
		slots := tableUpdates(t, ctx, conn, "run_slots")

		require.EqualValues(t, running, attempts.updates-attemptsBefore.updates)
		assert.EqualValues(t, running, attempts.hot-attemptsBefore.hot)
		assert.Zero(t, slots.updates-slotsBefore.updates, "a heartbeat must not write run_slots")
	})

	t.Run("DB-056 ending an attempt is a HOT update", func(t *testing.T) {
		runs := claimedAttempts(t, ctx, running)
		conn, err := testDB.Pool.Acquire(ctx)
		require.NoError(t, err)
		defer conn.Release()
		queries := store.New(conn)

		before := tableUpdates(t, ctx, conn, "run_attempts")
		for _, run := range runs {
			require.NoError(t, queries.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))
		}
		after := tableUpdates(t, ctx, conn, "run_attempts")

		require.EqualValues(t, running, after.updates-before.updates, "each run closes its one attempt")
		assert.EqualValues(t, running, after.hot-before.hot,
			"no index covers outcome, so closing an attempt writes no index entry")
	})

	t.Run("DB-056 taking a token from a project bucket is a HOT update", func(t *testing.T) {
		require.NoError(t, testDB.CleanTables(ctx))
		var options []string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT reloptions FROM pg_class WHERE oid = 'project_rate_limits'::regclass`).Scan(&options))
		assert.Subset(t, options, []string{"fillfactor=50", "autovacuum_vacuum_scale_factor=0.02"})

		conn, err := testDB.Pool.Acquire(ctx)
		require.NoError(t, err)
		defer conn.Release()
		bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{DefaultMaxTokens: 100000, DefaultRefillPerSec: 1000}, true)
		project := testutil.ID("proj-bucket-hot")
		take := func() {
			tx, err := conn.Begin(ctx)
			require.NoError(t, err)
			require.NoError(t, bp.TryConsumeInTx(ctx, tx, project))
			require.NoError(t, tx.Commit(ctx))
		}
		take() // the first take inserts the bucket

		// A HOT update needs room on the page of the row. The fill factor leaves
		// that room, and pruning makes more once the page is full, but pruning needs
		// the cleanup lock of the page, which the server does not give while another
		// process (a checkpoint, the background writer) holds a pin on it. A busy
		// shared server then costs the one update that finds the page full its HOT
		// chance. Few enough takes to fit in the room the fill factor leaves need no
		// pruning, so the count depends on the index layout alone.
		const takes = 40
		before := tableUpdates(t, ctx, conn, "project_rate_limits")
		for range takes {
			take()
		}
		after := tableUpdates(t, ctx, conn, "project_rate_limits")

		require.EqualValues(t, takes, after.updates-before.updates)
		assert.EqualValues(t, takes, after.hot-before.hot,
			"no index covers a column a take writes, so a take writes no index entry")
	})

	t.Run("DB-056 no index is kept that no query reads", func(t *testing.T) {
		for _, name := range []string{"idx_run_attempts_open", "record_entries_project_kind_seq", "idx_project_rate_limits_updated_at_desc"} {
			var found bool
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'public' AND indexname = $1)`, name).Scan(&found))
			assert.False(t, found, "%s only costs an entry on every write: every reader reaches an open attempt by run and attempt number, no query filters the Record by kind, and the one reader of the bucket recency reads a table of one row per project", name)
		}
	})
}
