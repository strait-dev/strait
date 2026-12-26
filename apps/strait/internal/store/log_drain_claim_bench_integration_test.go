//go:build integration

package store_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// BenchmarkClaimLogDrains measures one claim of up to 10 drains as the number of
// enabled drains grows, with none, 10 or all of them holding a run to send. Each
// claim is rolled back, so every iteration meets the same feed. The claims share
// one connection and autovacuum is off, as a long-running node has its plans
// cached.
func BenchmarkClaimLogDrains(b *testing.B) {
	ctx := context.Background()
	exec := func(b *testing.B, sql string) {
		b.Helper()
		_, err := testDB.Pool.Exec(ctx, sql)
		require.NoError(b, err)
	}
	tables := []string{"log_drains", "log_drain_cursors", "log_drain_feed"}
	for _, table := range tables {
		exec(b, `ALTER TABLE `+table+` SET (autovacuum_enabled = false)`)
		b.Cleanup(func() { exec(b, `ALTER TABLE `+table+` RESET (autovacuum_enabled)`) })
	}

	for _, drains := range []int{10, 1000} {
		for _, pending := range []int{0, 10, 1000} {
			if pending > drains {
				continue
			}
			b.Run(fmt.Sprintf("drains=%d/pending=%d", drains, pending), func(b *testing.B) {
				seedLogDrains(b, ctx, drains, pending)
				for _, table := range tables {
					exec(b, `VACUUM ANALYZE `+table)
				}

				conn, err := testDB.Pool.Acquire(ctx)
				require.NoError(b, err)
				defer conn.Release()
				claim := func(tx pgx.Tx) int {
					got, err := store.New(tx).ClaimLogDrains(ctx, logDrainTestScope, 10, 100, time.Minute, logDrainTestRetention)
					require.NoError(b, err)
					return len(got)
				}
				var claimed int
				b.ReportAllocs()
				for b.Loop() {
					b.StopTimer()
					tx, err := conn.Begin(ctx)
					require.NoError(b, err)
					b.StartTimer()
					claimed = claim(tx)
					b.StopTimer()
					require.NoError(b, tx.Rollback(ctx))
					b.StartTimer()
				}

				tx, err := conn.Begin(ctx)
				require.NoError(b, err)
				defer func() { _ = tx.Rollback(ctx) }()
				before := rowsReturned(b, ctx, tx, tables...)
				claim(tx)
				b.ReportMetric(float64(rowsReturned(b, ctx, tx, tables...)-before), "rows-read/op")
				b.ReportMetric(float64(claimed), "claimed/op")
			})
		}
	}
}

// passedRunsPerDrain is the feed rows a drain has already sent and no sweep has
// removed yet, as between two sweeps of a busy node.
const passedRunsPerDrain = 20

// seedLogDrains leaves one enabled drain in each of drains projects, every one
// caught up with its feed except the first pending of them.
func seedLogDrains(tb testing.TB, ctx context.Context, drains, pending int) {
	tb.Helper()
	require.NoError(tb, testDB.CleanTables(ctx))
	q := store.New(testDB.Pool)
	runs := make([]store.OutboxLogDrainRun, drains)
	for i := range drains {
		projectID := newID()
		require.NoError(tb, q.CreateLogDrain(ctx, &domain.LogDrain{
			ID: newID(), ProjectID: projectID, Name: "drain", DrainType: "http",
			EndpointURL: "https://logs.example.com/ingest", AuthType: "none", Enabled: true,
		}))
		runs[i] = store.OutboxLogDrainRun{ProjectID: projectID, RunID: newID()}
	}
	for range passedRunsPerDrain {
		require.NoError(tb, q.CreateOutboxLogDrainRuns(ctx, logDrainTestScope, runs))
	}
	claims, err := q.ClaimLogDrains(ctx, logDrainTestScope, drains, 100, time.Minute, logDrainTestRetention)
	require.NoError(tb, err)
	require.Len(tb, claims, drains)
	for _, claim := range claims {
		_, err := q.AdvanceLogDrain(ctx, claim, claim.UpTo, 0, domain.LogDrainAnswer{})
		require.NoError(tb, err)
	}
	if pending > 0 {
		require.NoError(tb, q.CreateOutboxLogDrainRuns(ctx, logDrainTestScope, runs[:pending]))
	}
}

// rowsReturned totals the rows and index entries the transaction has read from
// the tables so far.
func rowsReturned(tb testing.TB, ctx context.Context, tx pgx.Tx, tables ...string) (n int64) {
	tb.Helper()
	require.NoError(tb, tx.QueryRow(ctx, `
		SELECT COALESCE(sum(pg_stat_get_xact_tuples_returned(r.rel)), 0)::bigint
		FROM (
			SELECT t::regclass::oid AS rel FROM unnest($1::text[]) t
			UNION ALL
			SELECT indexrelid FROM pg_index WHERE indrelid = ANY (SELECT t::regclass::oid FROM unnest($1::text[]) t)
		) r`, tables).Scan(&n))
	return n
}
