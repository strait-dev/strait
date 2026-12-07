//go:build integration

package queue_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

// DB-056: the run tables leave room on each page for the next version of a row,
// and a heartbeat changes no indexed column, so it can be a HOT update and writes
// no index entry. It does not write run_slots at all.
func TestDB056HeartbeatsAreHOTUpdates(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, testDB.CleanTables(ctx))
	for _, table := range []string{"runs", "run_attempts", "run_slots", "run_events"} {
		var options []string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT reloptions FROM pg_class WHERE oid = $1::regclass`, table).Scan(&options))
		assert.Subset(t, options, []string{"fillfactor=80", "autovacuum_vacuum_scale_factor=0.02"}, table)
	}
	// Packages share one Postgres cluster, where another package's open
	// transaction can stop pages from being pruned. With pages this empty every
	// version a beat adds fits without pruning, so only an indexed column can
	// make an update non-HOT.
	setFillfactor := func(percent int) {
		for _, table := range []string{"run_attempts", "run_slots"} {
			_, err := testDB.Pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE %s SET (fillfactor = %d)`, table, percent))
			require.NoError(t, err)
		}
	}
	setFillfactor(10)
	t.Cleanup(func() { setFillfactor(80) })

	projectID := testutil.ID("heartbeat-hot-project")
	job := testutil.MustCreateJob(t, ctx, store.New(testDB.Pool), &testutil.JobOpts{ProjectID: &projectID})

	const running, beats = 300, 5
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), queue.PgQueConfig{
		TickInterval: 10 * time.Millisecond, ConsumerName: "heartbeat-hot-" + newID(), ReceiveWindow: running,
	})
	ids := make([]string, 0, running)
	for range running {
		require.NoError(t, q.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID}))
	}
	require.NoError(t, q.ForceTick(ctx, "http"))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		claimed, err := q.DequeueN(ctx, running-len(ids))
		require.NoError(c, err)
		for _, run := range claimed {
			ids = append(ids, run.ID)
		}
		require.Len(c, ids, running)
	}, 10*time.Second, 10*time.Millisecond)

	conn, err := testDB.Pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()
	st := store.New(conn)

	attemptsBefore := tableUpdates(t, ctx, conn, "run_attempts")
	slotsBefore := tableUpdates(t, ctx, conn, "run_slots")
	for range beats {
		require.NoError(t, st.BatchUpdateHeartbeat(ctx, ids))
	}
	attempts := tableUpdates(t, ctx, conn, "run_attempts")
	slots := tableUpdates(t, ctx, conn, "run_slots")

	updates := attempts.updates - attemptsBefore.updates
	require.EqualValues(t, running*beats, updates, "each beat updates each attempt once")
	assert.GreaterOrEqual(t, float64(attempts.hot-attemptsBefore.hot)/float64(updates), 0.95,
		"a heartbeat must not write an index entry of run_attempts")
	assert.Zero(t, slots.updates-slotsBefore.updates, "a heartbeat must not write run_slots")
}
