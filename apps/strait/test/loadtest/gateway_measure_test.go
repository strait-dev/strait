//go:build loadtest && integration

package loadtest

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	fleet "strait/internal/loadtest"
)

// gatewayMarker tags the test's own statements, so the server's can be told apart.
const gatewayMarker = "/* gateway-load */"

// requireStatementStats stops a run that could not measure the liveness write.
func requireStatementStats(t *testing.T) {
	t.Helper()
	_, err := testEnv.DB.Pool.Exec(t.Context(), gatewayMarker+` CREATE EXTENSION IF NOT EXISTS pg_stat_statements`)
	if err == nil {
		_, err = testEnv.DB.Pool.Exec(t.Context(), gatewayMarker+` SELECT pg_stat_statements_reset()`)
	}
	require.NoError(t, err, `run with STRAIT_TEST_POSTGRES_ARGS="shared_preload_libraries=pg_stat_statements max_connections=400 fsync=on"`)
}

// postgresSettings are the settings a reader of the numbers has to know. Test databases run with fsync
// off, which leaves the disk out of every write.
func postgresSettings(t *testing.T) map[string]string {
	t.Helper()
	rows, err := testEnv.DB.Pool.Query(t.Context(), gatewayMarker+`
		SELECT name, current_setting(name) FROM pg_settings
		WHERE name IN ('fsync', 'synchronous_commit', 'shared_buffers', 'max_connections')`)
	require.NoError(t, err)
	settings := map[string]string{}
	var name, value string
	_, err = pgx.ForEachRow(rows, []any{&name, &value}, func() error {
		settings[name] = value
		return nil
	})
	require.NoError(t, err)
	return settings
}

// livenessCost is what storing the heartbeats cost the database over the hold.
type livenessCost struct {
	Flushes int64 `json:"flushes"`
	// RowsPerFlush is how many workers one statement records.
	RowsPerFlush float64 `json:"rows_per_flush"`
	MeanMS       float64 `json:"mean_ms"`
	MaxMS        float64 `json:"max_ms"`
	// WALPerFlush and WALPerRow are the size of the write.
	WALPerFlush float64 `json:"wal_bytes_per_flush"`
	WALPerRow   float64 `json:"wal_bytes_per_row"`
	WALPerSec   float64 `json:"wal_bytes_per_sec"`
	// WALShare is the part of everything the database wrote.
	WALShare float64 `json:"wal_share"`
	// HOTRatio is the share of the updates of workers that touched no index.
	HOTRatio float64 `json:"hot_update_ratio"`
	// TableBytes is the workers table with its indexes.
	TableBytes int64 `json:"workers_table_bytes"`
	DeadRows   int64 `json:"workers_dead_rows"`
}

// databaseMark is where the counters of the database stood at the start of the hold.
type databaseMark struct {
	lsn          string
	updates, hot int64
}

func markDatabase(t *testing.T) databaseMark {
	t.Helper()
	ctx := t.Context()
	var m databaseMark
	_, err := testEnv.DB.Pool.Exec(ctx, gatewayMarker+` SELECT pg_stat_statements_reset()`)
	require.NoError(t, err)
	require.NoError(t, testEnv.DB.Pool.QueryRow(ctx, gatewayMarker+`
		SELECT pg_current_wal_lsn()::text, n_tup_upd, n_tup_hot_upd FROM pg_stat_user_tables WHERE relname = 'workers'`).
		Scan(&m.lsn, &m.updates, &m.hot))
	return m
}

// livenessStatement finds the liveness write of store.FlushWorkerLiveness.
const livenessStatement = `query LIKE '%UPDATE workers w SET%stream_lease_expires_at = GREATEST%' AND query LIKE '%unnest(%'`

func readLivenessCost(t *testing.T, since databaseMark, over time.Duration) livenessCost {
	t.Helper()
	ctx := t.Context()
	var c livenessCost
	var rows, wal, allWAL float64
	require.NoError(t, testEnv.DB.Pool.QueryRow(ctx, gatewayMarker+`
		SELECT coalesce(sum(calls), 0)::bigint, coalesce(sum(rows), 0)::float8,
		       coalesce(sum(total_exec_time) / nullif(sum(calls), 0), 0), coalesce(max(max_exec_time), 0),
		       coalesce(sum(wal_bytes), 0)::float8
		FROM pg_stat_statements WHERE `+livenessStatement).Scan(&c.Flushes, &rows, &c.MeanMS, &c.MaxMS, &wal))
	var updates, hot int64
	require.NoError(t, testEnv.DB.Pool.QueryRow(ctx, gatewayMarker+`
		SELECT n_tup_upd, n_tup_hot_upd, n_dead_tup, pg_total_relation_size(relid),
		       pg_wal_lsn_diff(pg_current_wal_lsn(), $1::pg_lsn)::float8
		FROM pg_stat_user_tables WHERE relname = 'workers'`, since.lsn).
		Scan(&updates, &hot, &c.DeadRows, &c.TableBytes, &allWAL))
	require.Positive(t, c.Flushes, "the liveness write is not in pg_stat_statements: its text has changed")

	c.RowsPerFlush = rows / float64(c.Flushes)
	c.WALPerFlush = wal / float64(c.Flushes)
	c.WALPerSec = wal / over.Seconds()
	if rows > 0 {
		c.WALPerRow = wal / rows
	}
	if allWAL > 0 {
		c.WALShare = wal / allWAL
	}
	if updates > since.updates {
		c.HOTRatio = float64(hot-since.hot) / float64(updates-since.updates)
	}
	return c
}

// statementCost is one statement of the server over the hold.
type statementCost struct {
	Query   string  `json:"query"`
	Calls   int64   `json:"calls"`
	TotalMS float64 `json:"total_ms"`
	MeanMS  float64 `json:"mean_ms"`
	MaxMS   float64 `json:"max_ms"`
}

// readTopStatements names the statements that took the most database time, which is where to look
// when the database is the limit.
func readTopStatements(t *testing.T) []statementCost {
	t.Helper()
	rows, err := testEnv.DB.Pool.Query(t.Context(), gatewayMarker+`
		SELECT left(regexp_replace(query, '\s+', ' ', 'g'), 140), calls, total_exec_time, mean_exec_time, max_exec_time
		FROM pg_stat_statements WHERE query NOT LIKE '%gateway-load%' ORDER BY total_exec_time DESC LIMIT 10`)
	require.NoError(t, err)
	top, err := pgx.CollectRows(rows, pgx.RowToStructByPos[statementCost])
	require.NoError(t, err)
	return top
}

// heartbeatWatch reads the stored heartbeats while the fleet holds.
type heartbeatWatch struct {
	project string
	probed  []string
	probe   *fleet.HeartbeatProbe
	fleet   *fleet.FleetController
	// overdue is the most any worker's stored heartbeat was older than one interval, over the
	// whole fleet. It misses no worker but cannot see a lag that ended between two reads.
	overdue   time.Duration
	heartbeat time.Duration
	err       error
}

const (
	heartbeatReadEvery = 100 * time.Millisecond
	// overdueReads is how many reads of the probed workers come between two of the whole fleet.
	overdueReads = 20
)

func newHeartbeatWatch(project string, f *fleet.FleetController, cfg fleet.FleetConfig) *heartbeatWatch {
	w := &heartbeatWatch{project: project, fleet: f, probe: fleet.NewHeartbeatProbe(), heartbeat: cfg.Heartbeat}
	for i := range cfg.Workers {
		if cfg.Probed(i) {
			w.probed = append(w.probed, fleet.FleetWorkerID(i))
		}
	}
	return w
}

// run reads until ctx ends. The rest of the watch is read after it returned.
func (w *heartbeatWatch) run(ctx context.Context) {
	ticker := time.NewTicker(heartbeatReadEvery)
	defer ticker.Stop()
	for i := 0; ; i++ {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		err := w.readProbed(ctx)
		if err == nil && i%overdueReads == 0 {
			err = w.readOverdue(ctx)
		}
		if err != nil && ctx.Err() == nil {
			w.err = err
		}
	}
}

func (w *heartbeatWatch) readProbed(ctx context.Context) error {
	w.probe.Sent(w.fleet.TakeBeats())
	rows, err := testEnv.DB.Pool.Query(ctx, gatewayMarker+`
		SELECT id, stream_lease_expires_at FROM workers
		WHERE project_id = $1 AND id = ANY($2) AND stream_lease_expires_at IS NOT NULL`, w.project, w.probed)
	if err != nil {
		return fmt.Errorf("read the probed workers: %w", err)
	}
	var id string
	var lease time.Time
	if _, err := pgx.ForEachRow(rows, []any{&id, &lease}, func() error {
		w.probe.Stored(id, lease.Add(-gatewayStreamLease), time.Now())
		return nil
	}); err != nil {
		return fmt.Errorf("read the probed workers: %w", err)
	}
	return nil
}

func (w *heartbeatWatch) readOverdue(ctx context.Context) error {
	var age float64
	if err := testEnv.DB.Pool.QueryRow(ctx, gatewayMarker+`
		SELECT coalesce(max(extract(epoch FROM clock_timestamp() - stream_lease_expires_at) + $2), 0)::float8
		FROM workers WHERE project_id = $1 AND status = 'active'`, w.project, gatewayStreamLease.Seconds()).Scan(&age); err != nil {
		return fmt.Errorf("read the oldest heartbeat: %w", err)
	}
	w.overdue = max(w.overdue, time.Duration(age*float64(time.Second))-w.heartbeat)
	return nil
}

// dispatchTimes is how long the assignments took to reach the workers.
type dispatchTimes struct {
	// Latencies are from the insert of the worker_tasks row, by the database's clock, to the
	// message in the worker's hands.
	Latencies []time.Duration
	// Unknown are the assignments with no row, and Repeated the ones that arrived twice.
	Unknown, Repeated int
	// Runs is how many distinct runs reached a worker.
	Runs int
}

func readDispatchTimes(t *testing.T, project string, assignments []fleet.FleetAssignment) dispatchTimes {
	t.Helper()
	rows, err := testEnv.DB.Pool.Query(t.Context(), gatewayMarker+`
		SELECT id::text, assigned_at FROM worker_tasks WHERE project_id = $1`, project)
	require.NoError(t, err)
	written := map[string]time.Time{}
	var id string
	var at time.Time
	_, err = pgx.ForEachRow(rows, []any{&id, &at}, func() error {
		written[id] = at
		return nil
	})
	require.NoError(t, err)

	d := dispatchTimes{Latencies: make([]time.Duration, 0, len(assignments))}
	seen, runs := map[string]bool{}, map[string]bool{}
	for _, a := range assignments {
		runs[a.RunID] = true
		if seen[a.ID] {
			d.Repeated++
			continue
		}
		seen[a.ID] = true
		at, ok := written[assignmentRowID(a.ID)]
		if !ok {
			d.Unknown++
			continue
		}
		d.Latencies = append(d.Latencies, time.Unix(0, a.At).Sub(at))
	}
	d.Runs = len(runs)
	return d
}

// assignmentRowID is the id of the row of an assignment, which may have its public form on the wire.
func assignmentRowID(id string) string {
	if _, decoded, err := domain.DecodeID(id); err == nil {
		return decoded.String()
	}
	return id
}

// stageTimes is where the time around the write of the row goes, in milliseconds.
type stageTimes struct {
	QueuedToClaimedP99 float64 `json:"queued_to_claimed_p99_ms"`
	ClaimedToRowP99    float64 `json:"claimed_to_row_p99_ms"`
	QueuedToRowP50     float64 `json:"queued_to_row_p50_ms"`
	QueuedToRowP99     float64 `json:"queued_to_row_p99_ms"`
	// RowToGateway is until a gateway process claimed the row. It is 0 in `all` mode, which writes the
	// row claimed.
	RowToGatewayP50 float64 `json:"row_to_gateway_p50_ms"`
	RowToGatewayP99 float64 `json:"row_to_gateway_p99_ms"`
}

func readStageTimes(t *testing.T, project string) stageTimes {
	t.Helper()
	var s stageTimes
	require.NoError(t, testEnv.DB.Pool.QueryRow(t.Context(), gatewayMarker+`
		WITH times AS (
			SELECT extract(epoch FROM r.started_at - r.queued_at) * 1000 AS claimed,
			       extract(epoch FROM t.assigned_at - r.started_at) * 1000 AS assigned,
			       extract(epoch FROM t.assigned_at - r.queued_at) * 1000 AS total,
			       extract(epoch FROM t.delivered_at - t.assigned_at) * 1000 AS taken
			FROM worker_tasks t JOIN runs r ON r.id = t.run_id AND r.project_id = t.project_id
			WHERE t.project_id = $1)
		SELECT coalesce(percentile_cont(0.99) WITHIN GROUP (ORDER BY claimed), 0)::float8,
		       coalesce(percentile_cont(0.99) WITHIN GROUP (ORDER BY assigned), 0)::float8,
		       coalesce(percentile_cont(0.50) WITHIN GROUP (ORDER BY total), 0)::float8,
		       coalesce(percentile_cont(0.99) WITHIN GROUP (ORDER BY total), 0)::float8,
		       coalesce(percentile_cont(0.50) WITHIN GROUP (ORDER BY taken), 0)::float8,
		       coalesce(percentile_cont(0.99) WITHIN GROUP (ORDER BY taken), 0)::float8
		FROM times`, project).Scan(&s.QueuedToClaimedP99, &s.ClaimedToRowP99, &s.QueuedToRowP50, &s.QueuedToRowP99,
		&s.RowToGatewayP50, &s.RowToGatewayP99))
	return s
}

// The health of the queue and of the tables on the path of a worker-mode run. The names are those of
// sysbench/health-thresholds.json, whose limits apply here too.

const gatewayHealthEvery = 5 * time.Second

// healthSeries is every reading of each metric over the hold.
type healthSeries struct {
	values map[string][]float64
	err    error
}

func (h *healthSeries) run(ctx context.Context, gateway *gatewayProcess) {
	h.values = map[string][]float64{}
	ticker := time.NewTicker(gatewayHealthEvery)
	defer ticker.Stop()
	for {
		if err := h.read(ctx); err != nil && ctx.Err() == nil {
			h.err = err
		}
		h.add("gateway.rss_bytes", procStatusKB(gateway.pid, "VmRSS:")*1024)
		h.add("machine.available_bytes", availableMemory())
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (h *healthSeries) add(name string, v float64) { h.values[name] = append(h.values[name], v) }

func (h *healthSeries) read(ctx context.Context) error {
	var wait *float64
	var xmin, ticksBehind, secondsBehind float64
	if err := testEnv.DB.Pool.QueryRow(ctx, gatewayMarker+`
		SELECT (SELECT percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM started_at - queued_at)) * 1000
		        FROM (SELECT started_at, queued_at FROM runs
		              WHERE started_at IS NOT NULL AND queued_at IS NOT NULL ORDER BY id DESC LIMIT 1000) newest)::float8,
		       (SELECT coalesce(max(extract(epoch FROM clock_timestamp() - xact_start)), 0) FROM pg_stat_activity
		        WHERE datname = current_database() AND backend_xmin IS NOT NULL AND pid <> pg_backend_pid()
		          AND backend_type <> 'autovacuum worker')::float8,
		       coalesce(max(unread.ticks), 0)::float8, coalesce(max(unread.secs), 0)::float8
		FROM pgque.subscription s CROSS JOIN LATERAL (
			SELECT count(*) AS ticks, extract(epoch FROM clock_timestamp() - min(t.tick_time)) AS secs
			FROM pgque.tick t WHERE t.tick_queue = s.sub_queue AND t.tick_id > s.sub_last_tick) unread`).
		Scan(&wait, &xmin, &ticksBehind, &secondsBehind); err != nil {
		return fmt.Errorf("read the queue health: %w", err)
	}
	if wait != nil {
		h.add("queue.wait_p99_ms", *wait)
	}
	h.add("xmin.age_secs", xmin)
	h.add("pgque.tick_lag", ticksBehind)
	h.add("pgque.tick_lag_secs", secondsBehind)

	rows, err := testEnv.DB.Pool.Query(ctx, gatewayMarker+`
		SELECT relname, n_dead_tup::float8, pg_total_relation_size(relid)::float8 FROM pg_stat_user_tables
		WHERE relname IN ('workers', 'worker_tasks', 'run_slots', 'strait_pgque_ready_events')`)
	if err != nil {
		return fmt.Errorf("read the table health: %w", err)
	}
	var table string
	var dead, size float64
	if _, err := pgx.ForEachRow(rows, []any{&table, &dead, &size}, func() error {
		h.add(table+".dead", dead)
		h.add(table+".bytes", size)
		return nil
	}); err != nil {
		return fmt.Errorf("read the table health: %w", err)
	}
	return nil
}

// healthTrend is the median of the first and the last third of a series, and its extremes.
type healthTrend struct {
	First float64 `json:"first"`
	Last  float64 `json:"last"`
	Min   float64 `json:"min"`
	Max   float64 `json:"max"`
	N     int     `json:"n"`
}

func (h *healthSeries) trends() map[string]healthTrend {
	trends := map[string]healthTrend{}
	for name, values := range h.values {
		third := max(len(values)/3, 1)
		trends[name] = healthTrend{
			First: medianOf(values[:third]), Last: medianOf(values[len(values)-third:]),
			Min: slices.Min(values), Max: slices.Max(values), N: len(values),
		}
	}
	return trends
}

func medianOf(values []float64) float64 {
	sorted := slices.Sorted(slices.Values(values))
	return sorted[len(sorted)/2]
}

// healthReadsToJudge is how many readings a rise is judged on. The rows and sizes of a table move
// with autovacuum, so each third of their series has to last a minute.
func healthReadsToJudge(metric string) int {
	if strings.HasSuffix(metric, ".dead") || strings.HasSuffix(metric, ".bytes") {
		return 36
	}
	return 12
}

// brokenHealthLimits judges the trends by the limits of the system benchmark.
func brokenHealthLimits(t *testing.T, trends map[string]healthTrend) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("sysbench", "health-thresholds.json"))
	require.NoError(t, err)
	var limits map[string]struct {
		Rise  float64 `json:"rise"`
		Ratio float64 `json:"ratio"`
		Max   float64 `json:"max"`
	}
	require.NoError(t, json.Unmarshal(data, &limits))
	var broken []string
	for _, name := range slices.Sorted(maps.Keys(limits)) {
		trend, ok := trends[name]
		if !ok {
			continue
		}
		limit := limits[name]
		if limit.Max > 0 && trend.Last > limit.Max {
			broken = append(broken, fmt.Sprintf("%s is %.0f, over its limit of %.0f", name, trend.Last, limit.Max))
		}
		if limit.Ratio > 0 && trend.N >= healthReadsToJudge(name) &&
			trend.Last > trend.First*limit.Ratio && trend.Last-trend.First > limit.Rise {
			broken = append(broken, fmt.Sprintf("%s rose from %.0f to %.0f", name, trend.First, trend.Last))
		}
	}
	return broken
}

// sumSeries reads Prometheus text and adds up the series of each name.
func sumSeries(r io.Reader) (map[string]float64, error) {
	values := map[string]float64{}
	lines := bufio.NewScanner(r)
	lines.Buffer(make([]byte, 0, 64<<10), 4<<20)
	for lines.Scan() {
		line := lines.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		name, _, _ := strings.Cut(line, " ")
		name, _, _ = strings.Cut(name, "{")
		// The value is the last field: none of these series has a timestamp.
		value, err := strconv.ParseFloat(line[strings.LastIndexByte(line, ' ')+1:], 64)
		if err != nil {
			continue
		}
		values[name] += value
	}
	if err := lines.Err(); err != nil {
		return nil, fmt.Errorf("read the metrics: %w", err)
	}
	return values, nil
}
