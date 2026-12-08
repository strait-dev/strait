//go:build loadtest

package loadtest

// TestP3WritesPerRun drives one steady trigger load through the real binary in `all` mode, waits
// until every run is completed and its outbox is published, and reports what the database did for
// each run: transactions, rows written by table (inserted, updated, deleted), outbox events by
// topic, WAL bytes, and how long a run took from its trigger to its completion.
//
// It is the measurement behind docs/architecture/run-lifecycle.md ("Writes per run") and prints
// one line in the Go benchmark format, so two builds compare with benchstat:
//
//	WRITES_PROFILE=1 LOADTEST_STRAIT_BIN=/path/to/strait go test -tags "loadtest integration" \
//	  -run TestP3WritesPerRun -count=1 -v ./test/loadtest/
//
// Settings: WRITES_RATE (triggers per second, default 100) and WRITES_SECONDS (default 15).
// Transactions per run exclude what an idle server does: the rate measured for five seconds
// before the load starts is subtracted over the whole run. With pg_stat_statements loaded
// (STRAIT_TEST_POSTGRES_ARGS="shared_preload_libraries=pg_stat_statements") the test also lists the
// write statements by calls per run.

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type writeCounters struct {
	transactions int64
	walLSN       string
	ins, upd     map[string]int64
	del, hotUpd  map[string]int64
}

func readWriteCounters(t *testing.T) writeCounters {
	t.Helper()
	ctx := context.Background()
	// The statistics of other sessions reach pg_stat views about a second after they happen.
	time.Sleep(2 * time.Second)
	var c writeCounters
	require.NoError(t, testEnv.DB.Pool.QueryRow(ctx,
		`SELECT xact_commit + xact_rollback FROM pg_stat_database WHERE datname = current_database()`).Scan(&c.transactions))
	require.NoError(t, testEnv.DB.Pool.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&c.walLSN))
	c.ins, c.upd, c.del, c.hotUpd = map[string]int64{}, map[string]int64{}, map[string]int64{}, map[string]int64{}
	rows, err := testEnv.DB.Pool.Query(ctx,
		`SELECT regexp_replace(relname, '_p[0-9]{8}$', '_pYYYYMMDD'), sum(n_tup_ins), sum(n_tup_upd), sum(n_tup_del), sum(n_tup_hot_upd)
		 FROM pg_stat_user_tables GROUP BY 1`)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var name string
		var ins, upd, del, hot int64
		require.NoError(t, rows.Scan(&name, &ins, &upd, &del, &hot))
		c.ins[name], c.upd[name], c.del[name], c.hotUpd[name] = ins, upd, del, hot
	}
	require.NoError(t, rows.Err())
	return c
}

func TestP3WritesPerRun(t *testing.T) {
	if os.Getenv("WRITES_PROFILE") == "" {
		t.Skip("set WRITES_PROFILE=1 to measure writes per run")
	}
	ctx := context.Background()
	rate := p3EnvInt("WRITES_RATE", 100)
	seconds := p3EnvInt("WRITES_SECONDS", 15)

	stack := startP0Stack(t)
	jobID := stack.createHTTPJob(t, "p3-writes")

	statements := true
	if _, err := testEnv.DB.Pool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pg_stat_statements`); err != nil {
		statements = false
	} else if _, err := testEnv.DB.Pool.Exec(ctx, `SELECT pg_stat_statements_reset()`); err != nil {
		statements = false
	}

	idleStart := readWriteCounters(t)
	time.Sleep(5 * time.Second)
	idleEnd := readWriteCounters(t)
	idlePerSecond := float64(idleEnd.transactions-idleStart.transactions) / 7.0

	if statements {
		_, _ = testEnv.DB.Pool.Exec(ctx, `SELECT pg_stat_statements_reset()`)
	}
	before := readWriteCounters(t)
	began := time.Now()
	res := stack.attackTriggers(t, jobID, p0Load{Name: "writes", Rate: rate, Duration: time.Duration(seconds) * time.Second})
	runs := res.Requests - res.Failures
	require.Positive(t, runs)
	require.Equal(t, runs, waitRunCount(t, jobID, "completed", runs, 90*time.Second), "every run completes")
	require.Eventually(t, func() bool {
		var pending int
		require.NoError(t, testEnv.DB.Pool.QueryRow(ctx,
			`SELECT count(*) FROM event_outbox WHERE published_at IS NULL`).Scan(&pending))
		return pending == 0
	}, 90*time.Second, 500*time.Millisecond, "the outbox is published")
	elapsed := time.Since(began)
	after := readWriteCounters(t)

	var walBytes int64
	require.NoError(t, testEnv.DB.Pool.QueryRow(ctx,
		`SELECT pg_wal_lsn_diff($1::pg_lsn, $2::pg_lsn)::bigint`, after.walLSN, before.walLSN).Scan(&walBytes))

	var p50, p99 float64
	require.NoError(t, testEnv.DB.Pool.QueryRow(ctx,
		`SELECT COALESCE(percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - created_at) * 1000), 0),
		        COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - created_at) * 1000), 0)
		 FROM runs WHERE definition_id = $1 AND state = 'completed'`, jobID).Scan(&p50, &p99))

	perRun := func(n int64) float64 { return float64(n) / float64(runs) }
	idle := idlePerSecond * elapsed.Seconds()
	transactions := (float64(after.transactions-before.transactions) - idle) / float64(runs)

	type tableWork struct {
		name               string
		ins, upd, del, hot float64
	}
	var tables []tableWork
	var rowsTotal float64
	for name := range after.ins {
		w := tableWork{
			name: name,
			ins:  perRun(after.ins[name] - before.ins[name]),
			upd:  perRun(after.upd[name] - before.upd[name]),
			del:  perRun(after.del[name] - before.del[name]),
			hot:  perRun(after.hotUpd[name] - before.hotUpd[name]),
		}
		if w.ins+w.upd+w.del >= 0.05 {
			tables = append(tables, w)
			rowsTotal += w.ins + w.upd + w.del
		}
	}
	slices.SortFunc(tables, func(a, b tableWork) int { return cmp.Compare(b.ins+b.upd+b.del, a.ins+a.upd+a.del) })
	var report strings.Builder
	for _, w := range tables {
		fmt.Fprintf(&report, "\n  %-34s ins %5.2f  upd %5.2f (hot %5.2f)  del %5.2f", w.name, w.ins, w.upd, w.hot, w.del)
	}
	t.Logf("WRITES-TABLES per run (idle transactions subtracted: %.1f/s):%s", idlePerSecond, report.String())

	topics, err := testEnv.DB.Pool.Query(ctx, `SELECT topic, count(*) FROM event_outbox GROUP BY 1 ORDER BY 2 DESC`)
	require.NoError(t, err)
	var topicReport strings.Builder
	for topics.Next() {
		var topic string
		var n int64
		require.NoError(t, topics.Scan(&topic, &n))
		fmt.Fprintf(&topicReport, " %s=%.2f", topic, perRun(n))
	}
	topics.Close()
	t.Logf("WRITES-OUTBOX events per run by topic:%s", topicReport.String())

	if statements {
		rows, err := testEnv.DB.Pool.Query(ctx, `
			SELECT calls, rows, left(regexp_replace(query, '\s+', ' ', 'g'), 150)
			FROM pg_stat_statements
			WHERE query ~* '^\s*(with|insert|update|delete)' AND query !~* 'pg_stat_statements'
			ORDER BY calls DESC LIMIT 30`)
		require.NoError(t, err)
		var stmtReport strings.Builder
		for rows.Next() {
			var calls, n int64
			var query string
			require.NoError(t, rows.Scan(&calls, &n, &query))
			fmt.Fprintf(&stmtReport, "\n  %6.2f calls/run %6.2f rows/run  %s", perRun(calls), perRun(n), query)
		}
		rows.Close()
		t.Logf("WRITES-STATEMENTS write statements by calls per run:%s", stmtReport.String())
	}

	// One line in the benchmark format, so benchstat compares two builds.
	fmt.Printf("BenchmarkWritesPerRun-1 1 %d ns/op %.2f tx/run %.2f rows/run %.0f wal-B/run %.1f done-p50-ms %.1f done-p99-ms\n",
		elapsed.Nanoseconds(), transactions, rowsTotal, float64(walBytes)/float64(runs), p50, p99)
	t.Logf("WRITES-SUMMARY runs=%d rate=%d/s transactions_per_run=%.2f rows_written_per_run=%.2f wal_bytes_per_run=%.0f done_p50=%.1fms done_p99=%.1fms",
		runs, rate, transactions, rowsTotal, float64(walBytes)/float64(runs), p50, p99)
}
