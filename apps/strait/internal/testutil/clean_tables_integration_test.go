//go:build integration

package testutil_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/testutil"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A write still in flight from the previous test holds some table when the next test cleans.
// Cleaning must wait for it, not take the tables it needs in an order that deadlocks with it.
func TestCleanTablesWithAWriterInFlight(t *testing.T) {
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "clean-tables")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })

	t.Run("TOOL-018 a writer that holds a late table and then needs an early one finishes", func(t *testing.T) {
		tx, err := db.Pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
		// The writer holds a table the truncate takes late, and goes on to a table it takes early.
		_, err = tx.Exec(ctx, `LOCK TABLE job_groups IN ROW EXCLUSIVE MODE`)
		require.NoError(t, err)

		var cleaned error
		var wg conc.WaitGroup
		wg.Go(func() { cleaned = db.CleanTables(ctx) })
		time.Sleep(300 * time.Millisecond)

		_, writeErr := tx.Exec(ctx, `LOCK TABLE record_heads IN ROW EXCLUSIVE MODE`)
		require.NoError(t, writeErr, "the writer is not chosen as the victim of a deadlock")
		require.NoError(t, tx.Commit(ctx))
		wg.Wait()

		assert.NoError(t, cleaned)
	})
}

// A consumer that was reading when the test ended still has its batch open, and the events of that
// batch are gone once the tables are cleaned. The next test that uses the same consumer name must
// read the events it sends, not the batch that no longer exists.
func TestCleanTablesResetsConsumers(t *testing.T) {
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "clean-consumers")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })

	t.Run("TOOL-020 a consumer with an open batch reads the events sent after cleaning", func(t *testing.T) {
		exec := func(query string, args ...any) {
			t.Helper()
			_, err := db.Pool.Exec(ctx, query, args...)
			require.NoError(t, err, query)
		}
		exec(`SELECT pgque.create_queue('clean_probe')`)
		exec(`SELECT pgque.register_consumer('clean_probe', 'c')`)
		exec(`SELECT pgque.send('clean_probe', 't', 'before'::text)`)
		exec(`SELECT pgque.force_next_tick('clean_probe')`)
		exec(`SELECT pgque.ticker('clean_probe')`)
		var opened int
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT count(*) FROM pgque.receive('clean_probe', 'c', 10)`).Scan(&opened))
		require.Equal(t, 1, opened, "the first test leaves its batch open")

		require.NoError(t, db.CleanTables(ctx))

		exec(`SELECT pgque.send('clean_probe', 't', 'after'::text)`)
		exec(`SELECT pgque.force_next_tick('clean_probe')`)
		exec(`SELECT pgque.ticker('clean_probe')`)
		var payloads []string
		rows, err := db.Pool.Query(ctx, `SELECT payload FROM pgque.receive('clean_probe', 'c', 10)`)
		require.NoError(t, err)
		for rows.Next() {
			var payload string
			require.NoError(t, rows.Scan(&payload))
			payloads = append(payloads, payload)
		}
		require.NoError(t, rows.Err())
		assert.Equal(t, []string{"after"}, payloads)
	})
}

// CleanTables truncates only what a test wrote. A table it skips must be empty, and the rows of a
// partitioned table live in its partitions.
func TestCleanTablesEmptiesWhatWasWritten(t *testing.T) {
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "clean-written")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })

	count := func(table string) int {
		t.Helper()
		var n int
		require.NoError(t, db.Pool.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&n))
		return n
	}
	file := func(table string) (node uint32) {
		t.Helper()
		require.NoError(t, db.Pool.QueryRow(ctx, "SELECT pg_relation_filenode($1::regclass)", table).Scan(&node))
		return node
	}
	_, err = db.Pool.Exec(ctx, `INSERT INTO organizations (external_ref) VALUES ('written')`)
	require.NoError(t, err)
	_, err = db.Pool.Exec(ctx, `INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
		VALUES (uuidv7(), 't', 'run', 'r', '{}')`)
	require.NoError(t, err)
	untouched := file("job_groups")

	require.NoError(t, db.CleanTables(ctx))

	t.Run("TOOL-074 a written table and a written partition are emptied", func(t *testing.T) {
		assert.Zero(t, count("organizations"))
		assert.Zero(t, count("event_outbox"))
	})
	t.Run("TOOL-074 a table nobody wrote is not truncated", func(t *testing.T) {
		assert.Equal(t, untouched, file("job_groups"))
	})
}
