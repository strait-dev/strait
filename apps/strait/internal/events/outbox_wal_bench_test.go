//go:build integration

package events_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"testing"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/require"
)

// BenchmarkOutboxWAL takes 100 runs from created to completed, publishes their
// events and exports them, and reports what that costs the event_outbox table and
// its indexes: write-ahead log bytes, heap rows written and index entries written,
// each per run. "analytics=off" is a node with no analytics store, where one write
// marks an event published and exported.
func BenchmarkOutboxWAL(b *testing.B) {
	for _, withAnalytics := range []bool{true, false} {
		name := "analytics=off"
		if withAnalytics {
			name = "analytics=on"
		}
		b.Run(name, func(b *testing.B) { benchmarkOutboxWAL(b, withAnalytics) })
	}
}

func benchmarkOutboxWAL(b *testing.B, withAnalytics bool) {
	b.Helper()
	const size = 100
	ctx := context.Background()
	require.NoError(b, eventsDB.CleanTables(ctx))
	_, err := eventsDB.Pool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pg_walinspect`)
	require.NoError(b, err)
	setup := benchQueries(b, store.New(eventsDB.Pool))
	project := testutil.ID("outbox-wal-bench-project")
	require.NoError(b, setup.CreateProject(ctx, &domain.Project{ID: project, OrgID: testutil.ID("outbox-wal-bench-org"), Name: "bench"}))
	job := testutil.MustCreateJob(b, ctx, setup, &testutil.JobOpts{ProjectID: &project})

	if ff := os.Getenv("OUTBOX_FF"); ff != "" {
		rows, err := eventsDB.Pool.Query(ctx, `SELECT inhrelid::regclass::text FROM pg_inherits WHERE inhparent = 'event_outbox'::regclass`)
		require.NoError(b, err)
		var parts []string
		for rows.Next() {
			var name string
			require.NoError(b, rows.Scan(&name))
			parts = append(parts, name)
		}
		rows.Close()
		for _, part := range parts {
			_, err := eventsDB.Pool.Exec(ctx, "ALTER TABLE "+part+" SET (fillfactor="+ff+")")
			require.NoError(b, err)
		}
	}
	config := events.Config{
		Store:     events.NewStore(setup),
		Dial:      func(context.Context) (events.Listener, error) { return nil, errors.New("not used by Drain") },
		BatchSize: size*3 + 1,
		Logger:    slog.New(slog.DiscardHandler),
	}
	if withAnalytics {
		config.Analytics = discardAnalytics{}
	}
	relay, err := events.NewRelay(config)
	require.NoError(b, err)

	cycle := func() {
		for range size {
			run := testutil.MustCreateRun(b, ctx, setup, job, nil)
			require.NoError(b, setup.UpdateRunStatus(ctx, run.ID, run.Status, domain.RunStateRunning, nil))
			require.NoError(b, setup.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))
		}
		require.NoError(b, relay.Drain(ctx))
		require.NoError(b, relay.ExportPending(ctx))
	}
	// The first pass creates the Record chain's head and signing key.
	cycle()
	_, err = eventsDB.Pool.Exec(ctx, `CHECKPOINT`)
	require.NoError(b, err)
	var start, end string
	require.NoError(b, eventsDB.Pool.QueryRow(ctx, `SELECT pg_current_wal_insert_lsn()::text`).Scan(&start))
	var rowsBefore int64
	require.NoError(b, eventsDB.Pool.QueryRow(ctx, `SELECT count(*) FROM event_outbox`).Scan(&rowsBefore))
	b.ReportAllocs()
	for b.Loop() {
		cycle()
	}
	b.StopTimer()
	require.NoError(b, eventsDB.Pool.QueryRow(ctx, `SELECT pg_current_wal_flush_lsn()::text`).Scan(&end))

	var wal, heapRecords, indexRecords float64
	require.NoError(b, eventsDB.Pool.QueryRow(ctx, `
		SELECT coalesce(sum(r.record_length), 0)::float8,
		       count(*) FILTER (WHERE c.relkind IN ('r', 'p') AND r.record_type IN ('INSERT', 'UPDATE', 'HOT_UPDATE', 'INSERT+INIT')),
		       count(*) FILTER (WHERE c.relkind = 'i' AND r.record_type LIKE 'INSERT_LEAF%')
		FROM pg_get_wal_records_info($1::pg_lsn, $2::pg_lsn) r
		JOIN pg_get_wal_block_info($1::pg_lsn, $2::pg_lsn, false) k
		  ON k.start_lsn = r.start_lsn AND k.block_id = 0
		JOIN pg_class c ON pg_relation_filenode(c.oid) = k.relfilenode AND c.relname LIKE 'event\_outbox\_p%'`,
		start, end).Scan(&wal, &heapRecords, &indexRecords))
	if os.Getenv("OUTBOX_WAL_DETAIL") != "" {
		rows, err := eventsDB.Pool.Query(ctx, `
			SELECT regexp_replace(c.relname, 'p[0-9]{8}', 'pDAY') AS rel, r.record_type, count(*), sum(r.record_length)::bigint, sum(r.fpi_length)::bigint
			FROM pg_get_wal_records_info($1::pg_lsn, $2::pg_lsn) r
			JOIN pg_get_wal_block_info($1::pg_lsn, $2::pg_lsn, false) k ON k.start_lsn = r.start_lsn AND k.block_id = 0
			JOIN pg_class c ON pg_relation_filenode(c.oid) = k.relfilenode AND c.relname LIKE 'event\_outbox\_p%'
			GROUP BY 1, 2 ORDER BY 4 DESC`, start, end)
		require.NoError(b, err)
		for rows.Next() {
			var rel, kind string
			var n, bytes, fpi int64
			require.NoError(b, rows.Scan(&rel, &kind, &n, &bytes, &fpi))
			fmt.Printf("DETAIL %-34s %-12s %6.2f rec/run %7.0f B/run %6.0f fpi-B/run\n", rel, kind, float64(n)/float64(b.N*size), float64(bytes)/float64(b.N*size), float64(fpi)/float64(b.N*size))
		}
		rows.Close()
	}
	var rowsAfter int64
	require.NoError(b, eventsDB.Pool.QueryRow(ctx, `SELECT count(*) FROM event_outbox`).Scan(&rowsAfter))
	runs := float64(b.N * size)
	b.ReportMetric(wal/runs, "outbox-wal-B/run")
	b.ReportMetric(float64(rowsAfter-rowsBefore)/runs, "events/run")
	b.ReportMetric(heapRecords/runs, "heap-writes/run")
	b.ReportMetric(indexRecords/runs, "index-entries/run")
}
