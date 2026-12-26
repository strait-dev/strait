//go:build integration

package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

func healthDB(t *testing.T) *testutil.TestDB {
	t.Helper()
	db, err := testutil.SetupSharedTestDB(t.Context(), "../../../migrations", "sysbench-health")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.WithoutCancel(t.Context())) })
	return db
}

func healthReaderOf(t *testing.T, dsn string) *healthReader {
	t.Helper()
	r, err := newHealthReader(t.Context(), dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.conn.Close(context.WithoutCancel(t.Context())) })
	return r
}

// onOneSession runs the statements on one session and makes it report its statistics at once.
func onOneSession(t *testing.T, pool *pgxpool.Pool, statements ...string) {
	t.Helper()
	conn, err := pool.Acquire(t.Context())
	require.NoError(t, err)
	defer conn.Release()
	for _, sql := range append(statements, "SELECT pg_stat_force_next_flush()", "SELECT 1") {
		_, err := conn.Exec(t.Context(), sql)
		require.NoError(t, err, sql)
	}
}

func TestHealthReader(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-040 every watched table and every threshold is in a migrated database", func(t *testing.T) {
		t.Parallel()

		db := healthDB(t)
		onOneSession(t, db.Pool, "SELECT pgque.create_queue('health')")
		limits, err := loadHealthLimits("")
		require.NoError(t, err)

		r := healthReaderOf(t, db.ConnStr)
		values, err := r.read(t.Context())

		require.NoError(t, err)
		assert.Empty(t, r.skipped)
		for _, table := range append([]string{"pgque_ticks", "pgque_subscriptions", "pgque_retries", "pgque_events"}, healthTables...) {
			assert.Contains(t, values, table+".dead")
			assert.Contains(t, values, table+".bytes")
			assert.Contains(t, values, table+".vacuums")
		}
		// A share and a size per row exist once a table has rows, a wait once a run started, and a
		// batch once there was a tick.
		for name := range limits {
			table, figure, _ := strings.Cut(name, ".")
			if figure == "dead_ratio" || figure == "bytes_per_row" {
				assert.Contains(t, values, table+".bytes", "the threshold %s names a table that is not read", name)
			} else if name != "queue.wait_p99_ms" && name != healthBatchMetric {
				assert.Contains(t, values, name, "the threshold %s names a number that is not read", name)
			}
		}
	})

	t.Run("LOAD-040 dead rows show until a vacuum removes them", func(t *testing.T) {
		t.Parallel()

		db := healthDB(t)
		onOneSession(t, db.Pool,
			"ALTER TABLE enqueue_outbox SET (autovacuum_enabled = off)",
			"SET session_replication_role = replica",
			"INSERT INTO enqueue_outbox (project_id, job_id) SELECT uuidv7(), uuidv7() FROM generate_series(1, 3000)",
			"DELETE FROM enqueue_outbox WHERE id IN (SELECT id FROM enqueue_outbox LIMIT 1500)")
		r := healthReaderOf(t, db.ConnStr)

		before, err := r.read(t.Context())
		require.NoError(t, err)
		onOneSession(t, db.Pool, "VACUUM enqueue_outbox")
		after, err := r.read(t.Context())
		require.NoError(t, err)

		assert.InDelta(t, 1500, before["enqueue_outbox.dead"], 1)
		assert.InDelta(t, 0.5, before["enqueue_outbox.dead_ratio"], 0.01)
		assert.Positive(t, before["enqueue_outbox.bytes_per_row"])
		assert.Zero(t, after["enqueue_outbox.dead"])
		assert.InDelta(t, before["enqueue_outbox.vacuums"]+1, after["enqueue_outbox.vacuums"], 0)
	})

	t.Run("LOAD-040 a transaction left open shows as the age of the oldest snapshot", func(t *testing.T) {
		t.Parallel()

		db := healthDB(t)
		tx, err := db.Pool.Begin(t.Context())
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()
		_, err = tx.Exec(t.Context(), "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
		require.NoError(t, err)
		_, err = tx.Exec(t.Context(), "SELECT count(*) FROM runs")
		require.NoError(t, err)
		onOneSession(t, db.Pool, "CREATE TABLE spent (n int)", "INSERT INTO spent VALUES (1)", "INSERT INTO spent VALUES (2)", "SELECT pg_sleep(1.1)")

		values, err := healthReaderOf(t, db.ConnStr).read(t.Context())

		require.NoError(t, err)
		assert.Greater(t, values["xmin.age_secs"], 1.0)
		assert.GreaterOrEqual(t, values["xmin.age_xids"], 3.0)
	})

	t.Run("LOAD-040 a consumer that does not read falls behind by its ticks", func(t *testing.T) {
		t.Parallel()

		db := healthDB(t)
		onOneSession(t, db.Pool, "SELECT pgque.create_queue('health')", "SELECT pgque.subscribe('health', 'reader')")
		r := healthReaderOf(t, db.ConnStr)
		before, err := r.read(t.Context())
		require.NoError(t, err)
		for range 3 {
			onOneSession(t, db.Pool, "SELECT pgque.send_batch('health', 'x', array_fill('1'::text, ARRAY[40]))")
			onOneSession(t, db.Pool, "SELECT pgque.force_next_tick('health')")
			onOneSession(t, db.Pool, "SELECT pgque.ticker('health')")
		}

		values, err := r.read(t.Context())

		require.NoError(t, err)
		assert.Zero(t, before["pgque.tick_lag"])
		assert.InDelta(t, 3, values["pgque.tick_lag"], 0)
		assert.Positive(t, values["pgque.tick_lag_secs"])
		assert.InDelta(t, 40, values["pgque.batch_events"], 0, "a tick on demand moves the event sequence and not the batch")
	})

	t.Run("LOAD-040 an older database leaves out what it does not have", func(t *testing.T) {
		t.Parallel()

		db := healthDB(t)
		onOneSession(t, db.Pool, "DROP TABLE runs CASCADE", "DROP SCHEMA pgque CASCADE")
		r := healthReaderOf(t, db.ConnStr)

		_, err := r.read(t.Context())
		require.NoError(t, err)
		values, err := r.read(t.Context())

		require.NoError(t, err)
		assert.Contains(t, values, "event_outbox.dead")
		assert.Contains(t, values, "xmin.age_secs")
		assert.NotContains(t, values, "runs.dead")
		assert.Contains(t, r.skipped, "pgque.tick_lag")
		assert.Contains(t, r.skipped, "pgque.batch_events")
		assert.Contains(t, r.skipped, "queue.wait_p99_ms")
	})
}

func TestHealthSampler(t *testing.T) {
	t.Parallel()

	db := healthDB(t)

	s, err := startHealthSampler(t.Context(), db.ConnStr, 20*time.Millisecond)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.samples) >= 5
	}, 10*time.Second, 10*time.Millisecond)
	rep, commits := s.stop(t.Context())

	assert.GreaterOrEqual(t, len(rep.Samples), 5, "LOAD-040 the sampler reads on its interval until it is stopped")
	assert.Equal(t, len(rep.Samples), rep.Metrics["runs.dead"].N)
	assert.Empty(t, rep.Notes)
	assert.GreaterOrEqual(t, commits, int64(5*(2+len(healthNumbers))), "the caller can take the sampler's transactions out of its count")
}
