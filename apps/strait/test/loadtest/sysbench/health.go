package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Every load carries the health of the tables and the queue below it: a load that holds its latency
// while its tables grow or its queue falls behind holds it only for now. The sampler reads the
// numbers every healthEvery, and a thresholds file says how far each may rise over the load.

const (
	// healthEvery is how often the sampler reads.
	healthEvery = 5 * time.Second
	// healthMinSamples is the fewest readings a rise is judged on: a minute.
	healthMinSamples = 12
	// healthMinTableSamples is the fewest for the rows and the size of a table. They move with
	// autovacuum, which looks at a table once a minute, so each third has to last a minute: a
	// shorter one compares two points of the same tooth and fails for where they fall on it.
	healthMinTableSamples = 36
	// healthMinRows is the fewest rows a table needs for its figures per row: on a smaller one a
	// handful of dead rows is a large share.
	healthMinRows = 1000
	// healthSessionName is the application name of the sampler's session.
	healthSessionName = "sysbench-health"
)

// healthTables are the tables on the path of a run whose size and dead rows are read. One that the
// database does not have, because its binary is older, is left out.
var healthTables = []string{
	"runs", "run_attempts", "run_slots", "run_events", "strait_pgque_ready_events",
	"event_outbox", "enqueue_outbox", "worker_tasks", "timers", "events",
}

// healthTablesSQL reads one row per table, summed over the partitions of a partitioned one. The
// event tables of PgQue, three for each route, are one entry.
const healthTablesSQL = statementMarker + `
	WITH watched AS (
		SELECT t.name, coalesce(part.relid::oid, c.oid) AS oid
		FROM unnest($1::text[]) AS t(name)
		JOIN pg_class c ON c.relname = t.name AND c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p')
		LEFT JOIN LATERAL (SELECT relid FROM pg_partition_tree(c.oid) WHERE isleaf) part ON true
		UNION ALL
		SELECT CASE c.relname WHEN 'tick' THEN 'pgque_ticks' WHEN 'subscription' THEN 'pgque_subscriptions'
			WHEN 'retry_queue' THEN 'pgque_retries' ELSE 'pgque_events' END, c.oid
		FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'pgque' AND c.relkind = 'r'
		  AND (c.relname IN ('tick', 'subscription', 'retry_queue') OR c.relname ~ '^event_[0-9]+(_[0-9]+)?$')
	)
	SELECT w.name, coalesce(sum(s.n_live_tup), 0)::float8, coalesce(sum(s.n_dead_tup), 0)::float8,
	       coalesce(sum(pg_total_relation_size(w.oid)), 0)::float8,
	       coalesce(sum(s.vacuum_count + s.autovacuum_count), 0)::float8
	FROM watched w LEFT JOIN pg_stat_all_tables s ON s.relid = w.oid
	GROUP BY w.name`

// healthNumber is a query of one row whose columns are the named metrics; a column may be null when
// there is nothing to read yet.
type healthNumber struct {
	names []string
	sql   string
}

var healthNumbers = []healthNumber{
	{
		// The oldest snapshot decides which dead rows a vacuum may remove. An autovacuum holds one
		// too and is left out, because it is the cure and not the cause.
		names: []string{"xmin.age_secs", "xmin.age_xids"},
		sql: statementMarker + `
	WITH held AS (
		SELECT extract(epoch FROM clock_timestamp() - xact_start)::float8 AS secs, age(backend_xmin)::float8 AS xids
		FROM pg_stat_activity
		WHERE datname = current_database() AND backend_xmin IS NOT NULL
		  AND pid <> pg_backend_pid() AND backend_type <> 'autovacuum worker'
		UNION ALL
		SELECT extract(epoch FROM clock_timestamp() - prepared)::float8, age(transaction)::float8
		FROM pg_prepared_xacts WHERE database = current_database()
		UNION ALL
		SELECT NULL, greatest(age(xmin), age(catalog_xmin))::float8 FROM pg_replication_slots
	)
	SELECT coalesce(max(secs), 0), coalesce(max(xids), 0) FROM held`,
	},
	{
		// What a consumer has not read: the ticks behind it, and how long ago the oldest was made.
		names: []string{"pgque.tick_lag", "pgque.tick_lag_secs"},
		sql: statementMarker + `
	SELECT coalesce(max(unread.ticks), 0)::float8, coalesce(max(unread.secs), 0)::float8
	FROM pgque.subscription s
	CROSS JOIN LATERAL (
		SELECT count(*) AS ticks, extract(epoch FROM clock_timestamp() - min(t.tick_time)) AS secs
		FROM pgque.tick t WHERE t.tick_queue = s.sub_queue AND t.tick_id > s.sub_last_tick
	) unread`,
	},
	{
		// Over the newest runs that started, so a backlog shows as the wait of the runs it reached.
		names: []string{healthWaitMetric},
		sql: statementMarker + `
	SELECT (percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM started_at - queued_at)) * 1000)::float8
	FROM (SELECT started_at, queued_at FROM runs
	      WHERE started_at IS NOT NULL AND queued_at IS NOT NULL ORDER BY id DESC LIMIT 1000) newest`,
	},
}

// healthBatchSQL counts the events ever sent and the ticks ever made. The events between two readings
// over the ticks between them are the size of a batch. The event sequence the ticks carry does not
// say it: a tick made on demand moves that sequence on by more than a thousand.
const healthBatchSQL = statementMarker + `
	SELECT (SELECT coalesce(sum(s.n_tup_ins), 0) FROM pg_stat_all_tables s
	        WHERE s.schemaname = 'pgque' AND s.relname ~ '^event_[0-9]+(_[0-9]+)?$')::float8,
	       (SELECT coalesce(sum(last.tick_id), 0) FROM pgque.queue q CROSS JOIN LATERAL (
	            SELECT t.tick_id FROM pgque.tick t WHERE t.tick_queue = q.queue_id ORDER BY t.tick_id DESC LIMIT 1
	        ) last)::float8`

// healthWaitMetric is how long a run waited to be claimed.
const healthWaitMetric = "queue.wait_p99_ms"

// healthBatchMetric is the mean events in a batch since the reading before.
const healthBatchMetric = "pgque.batch_events"

// healthSample is one reading of every metric the database has.
type healthSample struct {
	AtSecs float64            `json:"at_secs"`
	Values map[string]float64 `json:"values"`
}

// healthReader reads the health of one database. A query the database has no tables for is tried
// once and then left out.
type healthReader struct {
	conn *pgx.Conn
	// skipped says why a query is left out, by the first metric it would give.
	skipped map[string]string
	// commits is how many transactions the reader ran, for the caller to take out of its count.
	commits int64
	// events and ticks are the counts of the last reading, and counted says there was one.
	events, ticks float64
	counted       bool
}

func newHealthReader(ctx context.Context, dsn string) (*healthReader, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse the health sampler's address: %w", err)
	}
	cfg.RuntimeParams["statement_timeout"] = "4000"
	cfg.RuntimeParams["application_name"] = healthSessionName
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect the health sampler: %w", err)
	}
	return &healthReader{conn: conn, skipped: map[string]string{}}, nil
}

// read takes one reading.
func (r *healthReader) read(ctx context.Context) (map[string]float64, error) {
	values := map[string]float64{}
	if err := r.readTables(ctx, values); err != nil {
		return nil, err
	}
	for _, q := range healthNumbers {
		if err := r.unlessMissing(q.names[0], func() error { return r.readNumbers(ctx, q, values) }); err != nil {
			return nil, err
		}
	}
	if err := r.unlessMissing(healthBatchMetric, func() error { return r.readBatch(ctx, values) }); err != nil {
		return nil, err
	}
	return values, nil
}

// unlessMissing runs a query, and never again once it found that the database lacks what it reads.
func (r *healthReader) unlessMissing(name string, query func() error) error {
	if _, skip := r.skipped[name]; skip {
		return nil
	}
	err := query()
	if undefinedInDatabase(err) {
		r.skipped[name] = err.Error()
		return nil
	}
	return err
}

func (r *healthReader) readBatch(ctx context.Context, values map[string]float64) error {
	r.commits++
	var events, ticks float64
	if err := r.conn.QueryRow(ctx, healthBatchSQL).Scan(&events, &ticks); err != nil {
		return fmt.Errorf("read the batch size: %w", err)
	}
	if r.counted && ticks > r.ticks {
		values[healthBatchMetric] = max(events-r.events, 0) / (ticks - r.ticks)
	}
	r.events, r.ticks, r.counted = events, ticks, true
	return nil
}

func (r *healthReader) readTables(ctx context.Context, values map[string]float64) error {
	r.commits++
	rows, err := r.conn.Query(ctx, healthTablesSQL, healthTables)
	if err != nil {
		return fmt.Errorf("read the table statistics: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var live, dead, size, vacuums float64
		if err := rows.Scan(&name, &live, &dead, &size, &vacuums); err != nil {
			return fmt.Errorf("scan the table statistics: %w", err)
		}
		values[name+".live"] = live
		values[name+".dead"] = dead
		values[name+".bytes"] = size
		values[name+".vacuums"] = vacuums
		if live+dead >= healthMinRows {
			values[name+".dead_ratio"] = dead / (live + dead)
		}
		if live >= healthMinRows {
			values[name+".bytes_per_row"] = size / live
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read the table statistics: %w", err)
	}
	return nil
}

func (r *healthReader) readNumbers(ctx context.Context, q healthNumber, values map[string]float64) error {
	r.commits++
	found := make([]*float64, len(q.names))
	dest := make([]any, len(q.names))
	for i := range found {
		dest[i] = &found[i]
	}
	if err := r.conn.QueryRow(ctx, q.sql).Scan(dest...); err != nil {
		return fmt.Errorf("read %s: %w", strings.Join(q.names, ", "), err)
	}
	for i, name := range q.names {
		if found[i] != nil {
			values[name] = *found[i]
		}
	}
	return nil
}

// healthSampler reads the health of a database every healthEvery until it is stopped.
type healthSampler struct {
	cancel context.CancelFunc
	done   chan struct{}
	reader *healthReader

	mu      sync.Mutex
	samples []healthSample
	notes   []string
}

// startHealthSampler takes the first reading at once, so the series starts before the load.
func startHealthSampler(ctx context.Context, dsn string, every time.Duration) (*healthSampler, error) {
	reader, err := newHealthReader(ctx, dsn)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	s := &healthSampler{cancel: cancel, done: make(chan struct{}), reader: reader}
	started := time.Now()
	s.sample(ctx, started)
	go func() {
		defer close(s.done)
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.sample(ctx, started)
			}
		}
	}()
	return s, nil
}

func (s *healthSampler) sample(ctx context.Context, started time.Time) {
	values, err := s.reader.read(ctx)
	if ctx.Err() != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.notes = append(s.notes, fmt.Sprintf("reading at %.0f s: %v", time.Since(started).Seconds(), err))
		return
	}
	s.samples = append(s.samples, healthSample{AtSecs: time.Since(started).Seconds(), Values: values})
}

// stop ends the sampling and returns the series, with how many transactions reading it took.
func (s *healthSampler) stop(ctx context.Context) (report *healthReport, commits int64) {
	s.cancel()
	<-s.done
	_ = s.reader.conn.Close(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, name := range slices.Sorted(maps.Keys(s.reader.skipped)) {
		s.notes = append(s.notes, name+" is not in this database: "+s.reader.skipped[name])
	}
	return newHealthReport(s.samples, s.notes), s.reader.commits
}

// healthTrend is one metric over a load: the median of its first third and of its last third, so one
// reading taken right before or after an autovacuum does not decide, and its highest reading.
type healthTrend struct {
	First float64 `json:"first"`
	Last  float64 `json:"last"`
	Max   float64 `json:"max"`
	N     int     `json:"n"`
}

// healthReport is the health of the tables and the queue over one load.
type healthReport struct {
	Metrics map[string]healthTrend `json:"metrics"`
	// Samples is every reading, in order. The committed report leaves it out.
	Samples []healthSample `json:"samples,omitempty"`
	// Verdict is "pass", "fail", or why the numbers were not judged.
	Verdict string `json:"verdict"`
	// Failures are the limits the load broke.
	Failures []string `json:"failures,omitempty"`
	// TooShort are the metrics with too few readings to judge their rise.
	TooShort []string `json:"too_short,omitempty"`
	Notes    []string `json:"notes,omitempty"`
}

const (
	healthPass     = "pass"
	healthFail     = "fail"
	healthTooShort = "too short to judge a rise"
	healthNotHeld  = "not judged: the load was not held"
)

func newHealthReport(samples []healthSample, notes []string) *healthReport {
	series := map[string][]float64{}
	for _, s := range samples {
		for name, v := range s.Values {
			series[name] = append(series[name], v)
		}
	}
	rep := &healthReport{Metrics: make(map[string]healthTrend, len(series)), Samples: samples, Notes: notes}
	for name, values := range series {
		rep.Metrics[name] = trendOf(values)
	}
	return rep
}

func trendOf(values []float64) healthTrend {
	third := max(len(values)/3, 1)
	return healthTrend{
		First: median(values[:third]),
		Last:  median(values[len(values)-third:]),
		Max:   slices.Max(values),
		N:     len(values),
	}
}

// healthLimit is how far a metric may go over one load. A rise breaks the limit only when it is past
// both Rise and Ratio: the first keeps a small number from failing for doubling, the second keeps a
// large one from failing for its noise.
type healthLimit struct {
	// Rise is how much the last third may stand above the first.
	Rise float64 `json:"rise"`
	// Ratio is how many times the first third the last may be.
	Ratio float64 `json:"ratio"`
	// Max is the most the last third may be, whatever the first was. Zero means no such limit. It is
	// judged on a load too short to judge a rise too.
	Max float64 `json:"max"`
}

// healthLimits is the thresholds file: a limit for each metric it names.
type healthLimits map[string]healthLimit

//go:embed health-thresholds.json
var defaultHealthLimits []byte

// loadHealthLimits reads a thresholds file, or the built-in one when path is empty.
func loadHealthLimits(path string) (healthLimits, error) {
	data := defaultHealthLimits
	if path != "" {
		var err error
		if data, err = os.ReadFile(path); err != nil {
			return nil, fmt.Errorf("read the health thresholds: %w", err)
		}
	}
	return parseHealthLimits(data)
}

func parseHealthLimits(data []byte) (healthLimits, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var limits healthLimits
	if err := dec.Decode(&limits); err != nil {
		return nil, fmt.Errorf("decode the health thresholds: %w", err)
	}
	if len(limits) == 0 {
		return nil, errors.New("the health thresholds name no metric")
	}
	for name, l := range limits {
		if l.Rise < 0 || l.Ratio < 0 || l.Max < 0 || (l.Ratio == 0 && l.Max == 0) {
			return nil, fmt.Errorf("the health threshold of %s needs a ratio or a max, and no negative number", name)
		}
	}
	return limits, nil
}

// judge fills the verdict of the report. A metric the database does not have is not judged, so the
// same file serves an older binary.
func (r *healthReport) judge(limits healthLimits) {
	r.Failures, r.TooShort = nil, nil
	judged := false
	for _, name := range slices.Sorted(maps.Keys(limits)) {
		trend, ok := r.Metrics[name]
		if !ok {
			continue
		}
		limit := limits[name]
		if limit.Max > 0 && trend.Last > limit.Max {
			r.Failures = append(r.Failures, fmt.Sprintf("%s is %s, over its limit of %s", name, fnum(trend.Last), fnum(limit.Max)))
		}
		if limit.Ratio == 0 {
			continue
		}
		if trend.N < samplesToJudge(name) {
			r.TooShort = append(r.TooShort, name)
			continue
		}
		judged = true
		if trend.Last > trend.First*limit.Ratio && trend.Last-trend.First > limit.Rise {
			r.Failures = append(r.Failures, fmt.Sprintf("%s rose from %s to %s", name, fnum(trend.First), fnum(trend.Last)))
		}
	}
	switch {
	case len(r.Failures) > 0:
		r.Verdict = healthFail
	case judged:
		r.Verdict = healthPass
	default:
		r.Verdict = healthTooShort
	}
}

// samplesToJudge is how many readings of a metric its rise is judged on.
func samplesToJudge(metric string) int {
	for _, figure := range []string{".live", ".dead", ".dead_ratio", ".bytes", ".bytes_per_row"} {
		if strings.HasSuffix(metric, figure) {
			return healthMinTableSamples
		}
	}
	return healthMinSamples
}

// healthFailure is one load of one binary that broke a health limit.
type healthFailure struct {
	Binary string
	Load   string
	Why    []string
}

// errHealth is the error of a run whose loads broke a health limit. The results are written.
var errHealth = errors.New("queue health rose past its limits")

// healthGate returns an error that names every failure of the gated binaries, or of every binary
// when none is named.
func healthGate(failures []healthFailure, gated map[string]bool) error {
	var lines []string
	for _, f := range failures {
		if len(gated) == 0 || gated[f.Binary] {
			lines = append(lines, fmt.Sprintf("%s on %s: %s", f.Load, f.Binary, strings.Join(f.Why, "; ")))
		}
	}
	if len(lines) == 0 {
		return nil
	}
	return fmt.Errorf("%w:\n%s", errHealth, strings.Join(lines, "\n"))
}

// undefinedInDatabase reports whether a query failed because the database has no such table, column
// or schema, which an older binary's database does not.
func undefinedInDatabase(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && (pgErr.Code == "42P01" || pgErr.Code == "42703" || pgErr.Code == "3F000")
}
