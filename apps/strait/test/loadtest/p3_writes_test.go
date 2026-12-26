//go:build loadtest && integration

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
// WRITES_PATH picks what is run: "http" (default, an HTTP job), "worker" (a worker-mode job
// answered by a gRPC worker stream in this process) or "pipeline" (a pipeline of WRITES_STEPS
// linear HTTP steps, default 3; a unit is then one pipeline run, with all its steps).
// Transactions per run exclude what an idle server does: the rate measured for five seconds
// before the load starts is subtracted over the whole run. With pg_stat_statements loaded
// (STRAIT_TEST_POSTGRES_ARGS="shared_preload_libraries=pg_stat_statements") the test also lists the
// write statements by calls per run.

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

type writeCounters struct {
	// indexScans is idx_scan by "table.index".
	indexScans   map[string]int64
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
	c.indexScans = map[string]int64{}
	scans, err := testEnv.DB.Pool.Query(ctx,
		`SELECT regexp_replace(relname, '_p[0-9]{8}$', '_pYYYYMMDD') || '.' || regexp_replace(indexrelname, '_p[0-9]{8}', '_pYYYYMMDD'), sum(idx_scan)
		 FROM pg_stat_user_indexes GROUP BY 1`)
	require.NoError(t, err)
	for scans.Next() {
		var name string
		var n int64
		require.NoError(t, scans.Scan(&name, &n))
		c.indexScans[name] = n
	}
	require.NoError(t, scans.Err())
	scans.Close()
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

	path := cmp.Or(os.Getenv("WRITES_PATH"), "http")
	var env map[string]string
	if path == "worker" {
		env = map[string]string{"GRPC_ALLOW_PLAINTEXT": "true", "GRPC_PORT": strconv.Itoa(testutil.FreePort(t)), "GRPC_BIND_ADDR": "127.0.0.1"}
	}
	stack := startP0Stack(t, env)
	sc := newWritesScenario(t, stack, path, env)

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
	res := stack.attackPath(t, sc.triggerPath, p0Load{Name: "writes", Rate: rate, Duration: time.Duration(seconds) * time.Second})
	runs := res.Requests - res.Failures
	if res.FirstError != nil {
		t.Logf("first failed trigger: %s", res.FirstError)
	}
	require.Positive(t, runs)
	require.Equal(t, runs, sc.waitCompleted(t, runs, 90*time.Second), "every run completes")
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
	require.NoError(t, testEnv.DB.Pool.QueryRow(ctx, sc.latencySQL, sc.ownerID).Scan(&p50, &p99))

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

	// Indexes of the tables a run writes that no statement of the load read, with the index entries
	// each write costs. An index the load did not scan may still serve another route: the report
	// only narrows where to look.
	type indexWork struct {
		name    string
		perRun  float64
		columns string
	}
	var unused []indexWork
	idxRows, err := testEnv.DB.Pool.Query(ctx, `
		SELECT regexp_replace(c.relname, '_p[0-9]{8}$', '_pYYYYMMDD') || '.' || regexp_replace(i.relname, '_p[0-9]{8}', '_pYYYYMMDD'),
		       regexp_replace(regexp_replace(pg_get_indexdef(x.indexrelid), '^.* USING ', ''), '_p[0-9]{8}', '_pYYYYMMDD'),
		       regexp_replace(c.relname, '_p[0-9]{8}$', '_pYYYYMMDD')
		FROM pg_index x
		JOIN pg_class c ON c.oid = x.indrelid
		JOIN pg_class i ON i.oid = x.indexrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public' AND NOT x.indisunique AND NOT x.indisprimary AND c.relkind IN ('r', 'p')`)
	require.NoError(t, err)
	seen := map[string]bool{}
	for idxRows.Next() {
		var name, def, table string
		require.NoError(t, idxRows.Scan(&name, &def, &table))
		if seen[name] {
			continue
		}
		seen[name] = true
		written := perRun(after.ins[table]-before.ins[table]) + perRun(after.upd[table]-before.upd[table]-(after.hotUpd[table]-before.hotUpd[table]))
		if written >= 0.05 && after.indexScans[name]-before.indexScans[name] == 0 {
			unused = append(unused, indexWork{name: name, perRun: written, columns: def})
		}
	}
	idxRows.Close()
	slices.SortFunc(unused, func(a, b indexWork) int { return cmp.Compare(b.perRun, a.perRun) })
	var indexReport strings.Builder
	for _, w := range unused {
		fmt.Fprintf(&indexReport, "\n  %5.2f entries/run  %s  %s", w.perRun, w.name, w.columns)
	}
	t.Logf("WRITES-INDEXES secondary indexes the load never scanned, by entries written per run:%s", indexReport.String())

	// WAL bytes by relation, tables and indexes apart, from the WAL between the two readings. It needs
	// pg_walinspect, which the contrib package of the test image has.
	if _, err := testEnv.DB.Pool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pg_walinspect`); err == nil {
		walRows, err := testEnv.DB.Pool.Query(ctx, `
			SELECT COALESCE(regexp_replace(c.relname, '_p[0-9]{8}', '_pYYYYMMDD'), 'filenode ' || b.relfilenode::text) AS rel,
			       COALESCE(c.relkind::text, '?'),
			       sum(b.block_data_length + b.block_fpi_length)::bigint,
			       sum(b.block_fpi_length)::bigint,
			       count(*)
			FROM pg_get_wal_block_info($1::pg_lsn, $2::pg_lsn) b
			LEFT JOIN pg_class c ON pg_relation_filenode(c.oid) = b.relfilenode
			WHERE b.relforknumber = 0
			GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 25`, before.walLSN, after.walLSN)
		require.NoError(t, err)
		var walReport strings.Builder
		for walRows.Next() {
			var rel, kind string
			var bytes, fpi, blocks int64
			require.NoError(t, walRows.Scan(&rel, &kind, &bytes, &fpi, &blocks))
			fmt.Fprintf(&walReport, "\n  %7.0f B/run (%5.0f full-page)  %5.2f blocks/run  %s %s", float64(bytes)/float64(runs), float64(fpi)/float64(runs), perRun(blocks), kind, rel)
		}
		walRows.Close()
		t.Logf("WRITES-WAL bytes per run by relation (r table, i index):%s", walReport.String())

		idxWAL, err := testEnv.DB.Pool.Query(ctx, `
			SELECT regexp_replace(c.relname, '_p[0-9]{8}', '_pYYYYMMDD'),
			       sum(b.block_data_length + b.block_fpi_length)::bigint, count(*),
			       regexp_replace(regexp_replace(pg_get_indexdef(c.oid), '^.* ON ', ''), '_p[0-9]{8}', '_pYYYYMMDD')
			FROM pg_get_wal_block_info($1::pg_lsn, $2::pg_lsn) b
			JOIN pg_class c ON pg_relation_filenode(c.oid) = b.relfilenode AND c.relkind = 'i'
			WHERE b.relforknumber = 0
			GROUP BY c.oid, 1 ORDER BY 3 DESC, 2 DESC LIMIT 45`, before.walLSN, after.walLSN)
		require.NoError(t, err)
		var idxReport strings.Builder
		var idxEntries float64
		for idxWAL.Next() {
			var rel, def string
			var bytes, entries int64
			require.NoError(t, idxWAL.Scan(&rel, &bytes, &entries, &def))
			idxEntries += perRun(entries)
			fmt.Fprintf(&idxReport, "\n  %5.2f entries/run %5.0f B/run  %s  (%s)", perRun(entries), float64(bytes)/float64(runs), rel, def)
		}
		idxWAL.Close()
		t.Logf("WRITES-INDEXWAL index entries written per run (total %.1f):%s", idxEntries, idxReport.String())

		kinds, err := testEnv.DB.Pool.Query(ctx, `
			SELECT "resource_manager/record_type", count, combined_size, fpi_size
			FROM pg_get_wal_stats($1::pg_lsn, $2::pg_lsn, true)
			WHERE combined_size > 0 ORDER BY combined_size DESC LIMIT 14`, before.walLSN, after.walLSN)
		require.NoError(t, err)
		var kindReport strings.Builder
		for kinds.Next() {
			var kind string
			var n, size, fpi int64
			require.NoError(t, kinds.Scan(&kind, &n, &size, &fpi))
			fmt.Fprintf(&kindReport, "\n  %7.0f B/run (%5.0f full-page)  %6.2f records/run  %s", float64(size)/float64(runs), float64(fpi)/float64(runs), perRun(n), kind)
		}
		kinds.Close()
		t.Logf("WRITES-WALKINDS bytes per run by record type:%s", kindReport.String())
	}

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
	t.Logf("WRITES-SUMMARY path=%s runs=%d rate=%d/s transactions_per_run=%.2f rows_written_per_run=%.2f wal_bytes_per_run=%.0f done_p50=%.1fms done_p99=%.1fms",
		path, runs, rate, transactions, rowsTotal, float64(walBytes)/float64(runs), p50, p99)
}

// writesScenario is what one path of TestP3WritesPerRun triggers and how it knows a unit is done.
type writesScenario struct {
	triggerPath string
	// ownerID is the job or pipeline whose units are counted.
	ownerID string
	// doneSQL counts completed units of ownerID; latencySQL gives the p50 and p99 of a unit in ms.
	doneSQL, latencySQL string
}

func (sc writesScenario) waitCompleted(t *testing.T, want int, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var n int
		require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(), sc.doneSQL, sc.ownerID).Scan(&n))
		if n >= want || time.Now().After(deadline) {
			return n
		}
		time.Sleep(200 * time.Millisecond)
	}
}

const runLatencySQL = `
	SELECT COALESCE(percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - created_at) * 1000), 0),
	       COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - created_at) * 1000), 0)
	FROM runs WHERE definition_id = $1 AND state = 'completed'`

const pipelineLatencySQL = `
	SELECT COALESCE(percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - created_at) * 1000), 0),
	       COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - created_at) * 1000), 0)
	FROM runs WHERE kind = 'pipeline' AND definition_id = $1 AND state = 'completed'`

func newWritesScenario(t *testing.T, stack *p0Stack, path string, env map[string]string) writesScenario {
	t.Helper()
	switch path {
	case "http":
		jobID := stack.createHTTPJob(t, "p3-writes")
		return writesScenario{
			triggerPath: "/v2/jobs/" + jobID + "/trigger", ownerID: jobID,
			doneSQL:    `SELECT count(*) FROM runs WHERE definition_id = $1 AND state = 'completed'`,
			latencySQL: runLatencySQL,
		}
	case "worker":
		ensureWritesProject(t, stack)
		jobID := stack.createJob(t, "p3-writes-worker", "worker")
		var job struct {
			QueueName string `json:"queue"`
		}
		var raw json.RawMessage
		stack.do(t, http.MethodGet, "/v2/jobs/"+jobID, nil, &raw)
		require.NoError(t, json.Unmarshal(raw, &job), string(raw))
		require.NotEmpty(t, job.QueueName, string(raw))
		var key struct {
			Key string `json:"key"`
		}
		stack.do(t, http.MethodPost, "/v2/api-keys/", map[string]any{
			"project_id": stack.ProjectID, "name": "p3-writes-worker", "scopes": []string{"*"}, "expires_in_days": 1,
		}, &key)
		require.NotEmpty(t, key.Key)
		startWritesWorker(t, "127.0.0.1:"+env["GRPC_PORT"], key.Key, job.QueueName)
		return writesScenario{
			triggerPath: "/v2/jobs/" + jobID + "/trigger", ownerID: jobID,
			doneSQL:    `SELECT count(*) FROM runs WHERE definition_id = $1 AND state = 'completed'`,
			latencySQL: runLatencySQL,
		}
	case "pipeline":
		ensureWritesProject(t, stack)
		jobID := stack.createHTTPJob(t, "p3-writes-step")
		steps := make([]map[string]any, p3EnvInt("WRITES_STEPS", 3))
		for i := range steps {
			deps := []string{}
			if i > 0 {
				deps = []string{fmt.Sprintf("step%d", i-1)}
			}
			steps[i] = map[string]any{"step_ref": fmt.Sprintf("step%d", i), "step_type": "job", "job_id": jobID, "depends_on": deps}
		}
		slug := "p3-writes-wf-" + newID()
		var wf struct {
			ID string `json:"id"`
		}
		stack.do(t, http.MethodPost, "/v2/pipelines", map[string]any{
			"project_id": stack.ProjectID, "slug": slug, "name": slug, "steps": steps,
		}, &wf)
		require.NotEmpty(t, wf.ID)
		return writesScenario{
			triggerPath: "/v2/pipelines/" + wf.ID + "/trigger", ownerID: wf.ID,
			doneSQL:    `SELECT count(*) FROM runs WHERE kind = 'pipeline' AND definition_id = $1 AND state = 'completed'`,
			latencySQL: pipelineLatencySQL,
		}
	}
	require.FailNow(t, "WRITES_PATH must be http, worker or pipeline", path)
	return writesScenario{}
}

// startWritesWorker connects one worker stream that answers every assignment with a success, the
// way a worker whose handler does no work does, and stops it when the test ends.
func startWritesWorker(t *testing.T, addr, apiKey, queue string) {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := workerv1.NewWorkerServiceClient(conn).StreamTasks(
		metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+apiKey))
	require.NoError(t, err)
	registration := &workerv1.WorkerRegistration{
		WorkerId: "p3-writes-worker", Name: "p3-writes-worker", Hostname: "loadtest", SdkVersion: "1.0.0",
		SdkLanguage: "go", Queues: []string{queue}, SlotsTotal: 64, SlotsAvailable: 64,
		ProtocolVersion: protocol.Current().Protocol.Newest().String(),
	}
	require.NoError(t, stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{Registration: registration}}))
	_, err = stream.Recv()
	require.NoError(t, err)

	var sendMu sync.Mutex
	send := func(msg *workerv1.WorkerMessage) {
		sendMu.Lock()
		defer sendMu.Unlock()
		_ = stream.Send(msg)
	}
	var tokens protocol.TokenKeeper
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for {
			msg, err := stream.Recv()
			if err != nil {
				return
			}
			tokens.Receive(msg, time.Now())
			if a := msg.GetTaskAssignment(); a != nil {
				send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: &workerv1.TaskResult{
					RunId: a.GetRunId(), Status: "success", OutputJson: []byte(`{"ok":true}`), DurationMs: 1,
					AssignmentId: a.GetAssignmentId(), Attempt: a.GetAttempt(),
				}}})
			}
		}
	}()
	go func() {
		defer wg.Done()
		beat := time.NewTicker(5 * time.Second)
		defer beat.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-beat.C:
				send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Heartbeat{
					Heartbeat: &workerv1.Heartbeat{SlotsAvailable: 64, TimestampUnix: time.Now().Unix()},
				}})
				if refresh := tokens.Refresh(time.Now()); refresh != nil {
					send(refresh)
				}
			}
		}
	}()
	t.Cleanup(func() {
		cancel()
		_ = conn.Close()
		wg.Wait()
	})
}

// ensureWritesProject adds the project row the stack's project id names: a pipeline run and a worker
// key need a project that exists, which an HTTP job does not.
func ensureWritesProject(t *testing.T, stack *p0Stack) {
	t.Helper()
	require.NoError(t, store.New(testEnv.DB.Pool).CreateProject(context.Background(),
		&domain.Project{ID: stack.ProjectID, OrgID: "org-" + stack.ProjectID, Name: stack.ProjectID}))
}
