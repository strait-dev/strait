//go:build integration

package queue_test

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"strait/internal/store"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// heartbeatCostEnv turns on TestHeartbeatFlushCost, a measurement and not a check.
const heartbeatCostEnv = "STRAIT_HEARTBEAT_COST"

// TestHeartbeatFlushCost measures what one heartbeat flush of N running runs
// writes: the engine process beats every run it holds in one statement each
// HEARTBEAT_INTERVAL, so the cost per second of a process is the cost of a flush
// divided by the interval. It reports, for the steady state after the first
// flushes, the WAL bytes and records of a flush, its full page images, its
// latency, and the transactions it commits.
//
//	STRAIT_HEARTBEAT_COST=1000,10000 go test -tags integration -run TestHeartbeatFlushCost -v ./internal/queue/
func TestHeartbeatFlushCost(t *testing.T) {
	sizes := os.Getenv(heartbeatCostEnv)
	if sizes == "" {
		t.Skipf("set %s to a list of run counts, such as 1000,10000, to measure", heartbeatCostEnv)
	}
	ctx := context.Background()
	for _, count := range parseCounts(t, sizes) {
		setup, err := testDB.Pool.Acquire(ctx)
		require.NoError(t, err)
		_, err = setup.Exec(ctx, `SELECT pg_stat_force_next_flush()`)
		require.NoError(t, err)
		created := walCounters(t, ctx, setup)
		runs := claimedAttempts(t, ctx, count)
		_, err = setup.Exec(ctx, `SELECT pg_stat_force_next_flush()`)
		require.NoError(t, err)
		claimed := walCounters(t, ctx, setup)
		setup.Release()
		t.Logf("runs=%d for comparison, creating and claiming a run writes %.0f B of WAL", count,
			float64(claimed.bytes-created.bytes)/float64(count))
		ids := make([]string, len(runs))
		for i, run := range runs {
			ids[i] = run.ID
		}
		conn, err := testDB.Pool.Acquire(ctx)
		require.NoError(t, err)
		q := store.New(conn)

		const warmup, measured = 3, 12
		for range warmup {
			require.NoError(t, q.BatchUpdateHeartbeat(ctx, ids))
		}
		_, err = conn.Exec(ctx, `SELECT pg_stat_force_next_flush()`)
		require.NoError(t, err)
		before := walCounters(t, ctx, conn)
		var elapsed time.Duration
		for range measured {
			start := time.Now()
			require.NoError(t, q.BatchUpdateHeartbeat(ctx, ids))
			elapsed += time.Since(start)
		}
		_, err = conn.Exec(ctx, `SELECT pg_stat_force_next_flush()`)
		require.NoError(t, err)
		after := walCounters(t, ctx, conn)
		conn.Release()

		perFlush := func(v int64) float64 { return float64(v) / measured }
		t.Logf("runs=%d per flush: wal=%.0f B (%.1f B per run) records=%.0f fpi=%.1f rows updated=%.0f latency=%s",
			count, perFlush(after.bytes-before.bytes), perFlush(after.bytes-before.bytes)/float64(count),
			perFlush(after.records-before.records), perFlush(after.fpi-before.fpi),
			perFlush(after.updated-before.updated), (elapsed / measured).Round(100*time.Microsecond))
		for _, interval := range []time.Duration{5 * time.Second, 10 * time.Second} {
			t.Logf("runs=%d at HEARTBEAT_INTERVAL=%s per process: wal=%.1f KB/s statements=%.2f/s",
				count, interval, perFlush(after.bytes-before.bytes)/interval.Seconds()/1024, 1/interval.Seconds())
		}
	}
}

type walStats struct{ bytes, records, fpi, updated int64 }

// walCounters reads how far the cluster's WAL has been written, its record and full page image
// counts, and the rows updated in run_attempts. The position counts every session's writes; the
// counts are the session's own, so a caller reads them only for writes made on conn.
func walCounters(t *testing.T, ctx context.Context, conn *pgxpool.Conn) walStats {
	t.Helper()
	var stats walStats
	require.NoError(t, conn.QueryRow(ctx, `
		SELECT (pg_current_wal_insert_lsn() - '0/0'::pg_lsn)::bigint, w.wal_records, w.wal_fpi,
		       (SELECT n_tup_upd FROM pg_stat_user_tables WHERE relname = 'run_attempts')
		FROM pg_stat_wal w`).Scan(&stats.bytes, &stats.records, &stats.fpi, &stats.updated))
	return stats
}

func parseCounts(t *testing.T, list string) []int {
	t.Helper()
	fields := strings.Split(list, ",")
	counts := make([]int, 0, len(fields))
	for _, field := range fields {
		count, err := strconv.Atoi(strings.TrimSpace(field))
		require.NoError(t, err, "%s is a list of run counts", heartbeatCostEnv)
		counts = append(counts, count)
	}
	return counts
}
