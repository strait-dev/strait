//go:build !integration

package clickhouse

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

type scriptedQuery struct {
	columns []string
	rows    [][]driver.Value
	err     error
	rowsErr error
}

// recordedStatement is one query the scripted driver received.
type recordedStatement struct {
	sql  string
	args []driver.Value
}

type scriptedSQLState struct {
	mu           sync.Mutex
	statements   []recordedStatement
	queries      []scriptedQuery
	queryIndex   int
	execErr      error
	execCount    int
	acceptsExecs bool
}

type scriptedConnector struct {
	state *scriptedSQLState
}

func (c *scriptedConnector) Connect(context.Context) (driver.Conn, error) {
	return &scriptedConn{state: c.state}, nil
}

func (*scriptedConnector) Driver() driver.Driver {
	return scriptedDriver{}
}

type scriptedDriver struct{}

func (scriptedDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("scripted driver requires OpenDB")
}

type scriptedConn struct {
	state *scriptedSQLState
}

func (*scriptedConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("scripted driver does not prepare statements")
}

func (*scriptedConn) Close() error {
	return nil
}

func (*scriptedConn) Begin() (driver.Tx, error) {
	return nil, errors.New("scripted driver does not start transactions")
}

func (*scriptedConn) CheckNamedValue(*driver.NamedValue) error {
	return nil
}

func (c *scriptedConn) QueryContext(_ context.Context, statement string, args []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()

	recorded := recordedStatement{sql: statement, args: make([]driver.Value, len(args))}
	for i, a := range args {
		recorded.args[i] = a.Value
	}
	c.state.statements = append(c.state.statements, recorded)

	if c.state.queryIndex >= len(c.state.queries) {
		return nil, fmt.Errorf("unexpected query %d", c.state.queryIndex+1)
	}
	query := c.state.queries[c.state.queryIndex]
	c.state.queryIndex++
	if query.err != nil {
		return nil, query.err
	}
	return &scriptedRows{
		columns: query.columns,
		rows:    query.rows,
		rowsErr: query.rowsErr,
	}, nil
}

func (c *scriptedConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()

	if !c.state.acceptsExecs {
		return nil, errors.New("unexpected exec")
	}
	c.state.execCount++
	if c.state.execErr != nil {
		return nil, c.state.execErr
	}
	return driver.RowsAffected(1), nil
}

type scriptedRows struct {
	columns []string
	rows    [][]driver.Value
	index   int
	rowsErr error
}

func (r *scriptedRows) Columns() []string {
	if len(r.columns) > 0 {
		return r.columns
	}
	if len(r.rows) == 0 {
		return nil
	}
	columns := make([]string, len(r.rows[0]))
	for i := range columns {
		columns[i] = fmt.Sprintf("col_%d", i)
	}
	return columns
}

func (*scriptedRows) Close() error {
	return nil
}

func (r *scriptedRows) Next(dest []driver.Value) error {
	if r.index < len(r.rows) {
		copy(dest, r.rows[r.index])
		r.index++
		return nil
	}
	if r.rowsErr != nil {
		err := r.rowsErr
		r.rowsErr = nil
		return err
	}
	return io.EOF
}

func row(values ...driver.Value) []driver.Value {
	return values
}

func cols(count int) []string {
	columns := make([]string, count)
	for i := range columns {
		columns[i] = fmt.Sprintf("col_%d", i)
	}
	return columns
}

func q(values ...driver.Value) scriptedQuery {
	return scriptedQuery{
		columns: cols(len(values)),
		rows:    [][]driver.Value{row(values...)},
	}
}

func qRows(values ...[]driver.Value) scriptedQuery {
	columnCount := 0
	if len(values) > 0 {
		columnCount = len(values[0])
	}
	return scriptedQuery{
		columns: cols(columnCount),
		rows:    values,
	}
}

func newScriptedClient(t *testing.T, state *scriptedSQLState) *Client {
	t.Helper()

	db := sql.OpenDB(&scriptedConnector{state: state})
	t.Cleanup(func() {
		require.NoError(t, db.Close())
	})
	return &Client{db: db, logger: slog.Default()}
}

type successfulLiveCounter struct {
	total  int
	active int
	depth  int
}

func (q successfulLiveCounter) CountJobs(context.Context, string) (total, enabled int, err error) {
	return q.total, q.active, nil
}

func (q successfulLiveCounter) QueueDepth(context.Context, string) (int, error) {
	return q.depth, nil
}

func TestAnalyticsStore_GetPerformanceAnalyticsSuccess(t *testing.T) {
	t.Parallel()

	state := &scriptedSQLState{
		queries: []scriptedQuery{
			qRows(row("job-1", "email-digest", 1.25, 2.5, int64(6), int64(1))),
			q(int64(8), int64(2), int64(1), int64(0)),
			q(0.7273, 3.75),
		},
	}
	s := NewAnalyticsStore(newScriptedClient(t, state), successfulLiveCounter{
		total:  12,
		active: 9,
		depth:  4,
	})

	got, err := s.GetPerformanceAnalytics(context.Background(), "proj-1", 24)
	require.NoError(t, err)
	require.Len(t, got.SlowestJobs, 1)
	assert.Equal(t, store.JobPerformance{
		JobID:           "job-1",
		JobSlug:         "email-digest",
		AvgDurationSecs: 1.25,
		P95DurationSecs: 2.5,
		TotalRuns:       6,
		FailedRuns:      1,
	}, got.SlowestJobs[0])
	assert.Equal(t, store.ThroughputStats{
		Completed:   8,
		Failed:      2,
		TimedOut:    1,
		Canceled:    0,
		PeriodHours: 24,
	}, got.Throughput)
	assert.Equal(t, store.HealthSummary{
		TotalJobs:       12,
		ActiveJobs:      9,
		SuccessRate:     0.7273,
		AvgDurationSecs: 3.75,
		QueueDepth:      4,
	}, got.HealthSummary)
}

func TestAnalyticsStore_GetCostAnalyticsSuccess_INS002(t *testing.T) {
	t.Parallel()

	state := &scriptedSQLState{
		queries: []scriptedQuery{
			q(int64(1200), int64(55), int64(3)),
			qRows(row("job-1", "email-digest", int64(900), int64(2))),
		},
	}
	s := NewAnalyticsStore(newScriptedClient(t, state), nil)
	from, to := longRange()

	got, err := s.GetCostAnalytics(context.Background(), "proj-1", from, to)
	require.NoError(t, err)
	assert.Equal(t, int64(1200), got.TotalSpendMicrousd)
	assert.Equal(t, int64(55), got.ReportedCostMicrousd)
	assert.Equal(t, 3, got.RunCount)
	require.Len(t, got.ByJob, 1)
	assert.Equal(t, store.CostByJob{
		JobID:        "job-1",
		JobSlug:      "email-digest",
		CostMicrousd: 900,
		RunCount:     2,
	}, got.ByJob[0])
}

// Reported cost is a total of its own and stays out of the priced one. USE-061.
func TestAnalyticsStore_GetCostTrendsReportedCost(t *testing.T) {
	t.Parallel()
	from, to := longRange()
	day := time.Date(2025, 2, 3, 0, 0, 0, 0, time.UTC)
	state := &scriptedSQLState{queries: []scriptedQuery{qRows(
		row(day.AddDate(0, 0, -1), int64(0), int64(7), int64(1)),
		row(day, int64(100), int64(9), int64(2)),
	)}}

	got, err := NewAnalyticsStore(newScriptedClient(t, state), nil).GetCostTrends(context.Background(), "proj-1", from, to)
	require.NoError(t, err)
	assert.Equal(t, []store.CostTrendPoint{
		{Period: "2025-02-02T00:00:00Z", ReportedCostMicrousd: 7, RunCount: 1},
		{Period: "2025-02-03T00:00:00Z", SpendMicrousd: 100, RunCount: 2, ReportedCostMicrousd: 9},
	}, got)
}

func TestAnalyticsStore_SuccessfulRowScans_INS027(t *testing.T) {
	t.Parallel()

	period := time.Date(2025, 2, 3, 4, 0, 0, 0, time.UTC)
	later := period.Add(time.Hour)
	webhookURL := "https://user:pass@example.com/hook?token=secret"
	state := &scriptedSQLState{
		queries: []scriptedQuery{
			qRows(row(period, int64(100), int64(0), int64(2))),
			qRows(row("job-1", "email-digest", int64(200), int64(3))),
			qRows(row("run-1", "job-1", int64(300), 100.0, 20.0, 10.0)),
			q(int64(4), int64(3), int64(1), int64(0), 45.5),
			qRows(row(period, int64(7), int64(2), int64(1), int64(10))),
			qRows(row("<1s", int64(2)), row("1-5s", int64(6))),
			qRows(
				row("deadline exceeded", int64(2), period, "run-old"),
				row("timeout waiting for worker", int64(3), later, "run-new"),
				row("panic: boom", int64(1), period, "run-panic"),
			),
			q(int64(10), int64(8), int64(1), int64(1), 0.8, 12.5, 20.5, 28.5),
			qRows(row("api", int64(5), int64(4), int64(1), 10.5)),
			qRows(row(period, int64(3), int64(1), 11.0, 19.0)),
			qRows(row("job-1", "email-digest", int64(7), 0.9, 13.0, int64(444))),
			qRows(row("job-1", "email-digest", int64(9), 0.8, int64(2), int64(1))),
			qRows(row("version-1", int64(4), int64(3), int64(1), 9.5)),
			qRows(row("job-1", "email-digest", int64(500), int64(5), 100.0)),
			qRows(row("job-1", "email-digest", int64(2), int64(5), 0.4)),
			qRows(row("env", "prod", int64(10), int64(9), int64(1), 15.0)),
			qRows(row("env", "prod", int64(2), int64(10), 0.2)),
			qRows(row("env", "prod", int64(1000), int64(10))),
			qRows(row("send-email", 11.0, 17.0, int64(3), 0.33)),
			qRows(row(period, int64(8), int64(1), int64(1))),
			q(int64(10), int64(8), int64(1), 0.8, 33.0),
			qRows(row(webhookURL, int64(5), int64(4), int64(1), int64(0), 10.0, 20.0)),
			qRows(row(webhookURL, period, 0.8, 12.0)),
			qRows(row(webhookURL, int64(2), int64(10), 0.2, "")),
			qRows(row(period, int64(3), int64(2), int64(1))),
			q(10.0, 8.0, 20.0, 30.0, int64(5)),
			q(100.0, 3000.0, 12.5),
			qRows(row("api", int64(100), int64(2), 0.0), row("cron", int64(300), int64(3), 0.0)),
		},
	}
	s := NewAnalyticsStore(newScriptedClient(t, state), nil)
	from, to := longRange()

	trends, err := s.GetCostTrends(context.Background(), "proj-1", from, to)
	require.NoError(t, err)
	require.Len(t, trends, 1)
	assert.Equal(t, period.Format(time.RFC3339), trends[0].Period)
	assert.Equal(t, int64(100), trends[0].SpendMicrousd)

	topCosts, err := s.GetTopCosts(context.Background(), "proj-1", from, to, 10)
	require.NoError(t, err)
	require.Len(t, topCosts, 1)
	assert.Equal(t, "job", topCosts[0].ItemType)
	assert.Equal(t, int64(200), topCosts[0].CostMicrousd)

	outliers, err := s.GetCostOutliers(context.Background(), "proj-1", from, to, 2.0)
	require.NoError(t, err)
	require.Len(t, outliers, 1)
	assert.InDelta(t, 10.0, outliers[0].DeviationsAbove, 0.001)

	approvals, err := s.GetApprovalStats(context.Background(), "proj-1", from, to)
	require.NoError(t, err)
	assert.Equal(t, 4, approvals.TotalRequested)
	assert.InDelta(t, 45.5, approvals.AvgApprovalTimeSecs, 0.001)

	timeline, err := s.GetRunTimeline(context.Background(), "proj-1", from, to, "day")
	require.NoError(t, err)
	require.Len(t, timeline, 1)
	assert.Equal(t, 10, timeline[0].Total)

	durations, err := s.GetRunDurationDistribution(context.Background(), "proj-1", from, to)
	require.NoError(t, err)
	require.Len(t, durations, 2)
	assert.InDelta(t, 25.0, durations[0].Pct, 0.001)
	assert.InDelta(t, 75.0, durations[1].Pct, 0.001)

	reasons, err := s.GetRunFailureReasons(context.Background(), "proj-1", from, to, 10)
	require.NoError(t, err)
	require.Len(t, reasons, 2)
	assert.Equal(t, "timeout", reasons[0].Message)
	assert.Equal(t, 5, reasons[0].Count)
	assert.Equal(t, "run-new", reasons[0].ExampleRunID)
	assert.Equal(t, "panic", reasons[1].Message)

	summary, err := s.GetRunSummary(context.Background(), "proj-1", from, to)
	require.NoError(t, err)
	assert.Equal(t, 10, summary.Total)
	assert.InDelta(t, 0.8, summary.SuccessRate, 0.001)
	assert.InDelta(t, 20.5, summary.P95DurationMs, 0.001)
	assert.InDelta(t, 28.5, summary.P99DurationMs, 0.001)

	byTrigger, err := s.GetRunsByTrigger(context.Background(), "proj-1", from, to)
	require.NoError(t, err)
	require.Len(t, byTrigger, 1)
	assert.Equal(t, "api", byTrigger[0].TriggerType)

	history, err := s.GetJobHistory(context.Background(), "proj-1", "job-1", from, to, "day")
	require.NoError(t, err)
	require.Len(t, history, 1)
	assert.Equal(t, period.Format(time.RFC3339), history[0].Period)

	comparison, err := s.GetJobComparison(context.Background(), "proj-1", []string{"job-1"}, from, to)
	require.NoError(t, err)
	require.Len(t, comparison, 1)
	assert.Equal(t, int64(444), comparison[0].Cost)

	reliability, err := s.GetJobReliability(context.Background(), "proj-1", from, to, 10)
	require.NoError(t, err)
	require.Len(t, reliability, 1)
	assert.Equal(t, 1, reliability[0].ConsecutiveFailures)

	versions, err := s.GetRunsByVersion(context.Background(), "proj-1", "job-1", from, to)
	require.NoError(t, err)
	require.Len(t, versions, 1)
	assert.Equal(t, "version-1", versions[0].VersionID)

	rankings, err := s.GetJobCostRanking(context.Background(), "proj-1", from, to, 10)
	require.NoError(t, err)
	require.Len(t, rankings, 1)
	assert.InDelta(t, 100.0, rankings[0].AvgCostPerRun, 0.001)

	failingJobs, err := s.GetTopFailingJobs(context.Background(), "proj-1", from, to, 10)
	require.NoError(t, err)
	require.Len(t, failingJobs, 1)
	assert.InDelta(t, 0.4, failingJobs[0].FailureRate, 0.001)

	tagSummary, err := s.GetTagSummary(context.Background(), "proj-1", from, to, 10)
	require.NoError(t, err)
	require.Len(t, tagSummary, 1)
	assert.Equal(t, "env", tagSummary[0].TagKey)

	failingTags, err := s.GetTopFailingTags(context.Background(), "proj-1", from, to, 10)
	require.NoError(t, err)
	require.Len(t, failingTags, 1)
	assert.Equal(t, 2, failingTags[0].Failed)

	tagCosts, err := s.GetTagCost(context.Background(), "proj-1", from, to, 10)
	require.NoError(t, err)
	require.Len(t, tagCosts, 1)
	assert.Equal(t, int64(1000), tagCosts[0].TotalCost)

	stepDurations, err := s.GetPipelineStepDurations(context.Background(), "proj-1", "pipeline-1", from, to)
	require.NoError(t, err)
	require.Len(t, stepDurations, 1)
	assert.Equal(t, "send-email", stepDurations[0].StepRef)

	completions, err := s.GetPipelineCompletionRates(context.Background(), "proj-1", from, to, "day")
	require.NoError(t, err)
	require.Len(t, completions, 1)
	assert.Equal(t, 8, completions[0].Completed)

	pipelineSummary, err := s.GetPipelineSummary(context.Background(), "proj-1", from, to)
	require.NoError(t, err)
	assert.Equal(t, 10, pipelineSummary.Total)

	webhookStats, err := s.GetWebhookDeliveryStats(context.Background(), "proj-1", from, to)
	require.NoError(t, err)
	require.Len(t, webhookStats, 1)
	assert.NotContains(t, webhookStats[0].URL, "secret")

	webhookHealth, err := s.GetWebhookEndpointHealth(context.Background(), "proj-1", from, to, "day")
	require.NoError(t, err)
	require.Len(t, webhookHealth, 1)
	assert.Equal(t, period.Format(time.RFC3339), webhookHealth[0].Period)
	assert.NotContains(t, webhookHealth[0].URL, "pass")

	failingWebhooks, err := s.GetTopFailingWebhooks(context.Background(), "proj-1", from, to, 10)
	require.NoError(t, err)
	require.Len(t, failingWebhooks, 1)
	assert.Equal(t, 2, failingWebhooks[0].Failed)
	assert.NotContains(t, failingWebhooks[0].URL, "token")

	eventVolume, err := s.GetEventVolume(context.Background(), "proj-1", from, to, "day")
	require.NoError(t, err)
	require.Len(t, eventVolume, 1)
	assert.Equal(t, 3, eventVolume[0].Created)

	latency, err := s.GetEventLatency(context.Background(), "proj-1", from, to)
	require.NoError(t, err)
	assert.Equal(t, 5, latency.Count)

	forecast, err := s.GetCostForecast(context.Background(), "proj-1", from, to)
	require.NoError(t, err)
	assert.InDelta(t, 3000.0, forecast.ProjectedMonthly, 0.001)

	costByTrigger, err := s.GetCostByTrigger(context.Background(), "proj-1", from, to)
	require.NoError(t, err)
	require.Len(t, costByTrigger, 2)
	assert.InDelta(t, 25.0, costByTrigger[0].Pct, 0.001)
	assert.InDelta(t, 75.0, costByTrigger[1].Pct, 0.001)
}

// An ALTER TABLE takes the locks of its table also when it changes nothing, so it is sent only when it is needed.
func TestCreateSchema_AltersOnlyWhatIsMissing(t *testing.T) {
	t.Parallel()
	looks := len(schemaAlterations) + len(tokenWindows) + 1 // and the average of run_stats_daily
	const always = 1 + 11 + 2*2                             // the rename of a table, the tables, and each view with its query

	for name, tt := range map[string]struct {
		there int64
		execs int
	}{
		"EVT-229 every change of an older schema is made": {there: 0, execs: always + looks},
		"EVT-229 a current schema has no table to alter":  {there: 1, execs: always},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			state := &scriptedSQLState{acceptsExecs: true}
			for range looks {
				state.queries = append(state.queries, q(tt.there))
			}
			require.NoError(t, CreateSchema(t.Context(), newScriptedClient(t, state)))
			assert.Equal(t, tt.execs, state.execCount)
			assert.Equal(t, looks, state.queryIndex)
		})
	}
}

// A statement that met one of another process is sent again; any other error ends the schema step at once.
func TestChangeSchema_RetriesOnlyABusyTable(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		err   error
		execs int
	}{
		"EVT-229 a lock held by another statement":   {&clickhouse.Exception{Code: codeTimeoutExceeded}, schemaRetry.Attempts},
		"EVT-229 a rename that another one began":    {&clickhouse.Exception{Code: codeBadArguments, Message: "affected by mutation"}, schemaRetry.Attempts},
		"EVT-229 a statement the server cannot take": {&clickhouse.Exception{Code: codeBadArguments, Message: "bad"}, 1},
		"EVT-229 a server that is gone":              {errors.New("connection refused"), 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			state := &scriptedSQLState{acceptsExecs: true, execErr: tt.err}
			require.ErrorIs(t, changeSchema(t.Context(), newScriptedClient(t, state), "ALTER TABLE t"), tt.err)
			assert.Equal(t, tt.execs, state.execCount)
		})
	}
}

func TestExporter_DefaultMaxBufferRecordsAndNilSnapshot(t *testing.T) {
	t.Parallel()

	var nilExporter *Exporter
	assert.Equal(t, 10000, nilExporter.maxBufferRecords())
	assert.Nil(t, nilExporter.PendingSnapshot())
}

func TestPgHealthAdapter_QueryErrors(t *testing.T) {
	t.Parallel()

	cfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:1/strait?sslmode=disable")
	require.NoError(t, err)
	cfg.MaxConns = 1

	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	adapter := NewPgHealthAdapter(pool)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	_, _, err = adapter.CountJobs(ctx, "proj-1")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "count jobs")

	_, err = adapter.QueueDepth(ctx, "proj-1")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "queue depth")
}

// A state change is not a failure reason, whatever its level: its message only
// names the state the run moved to.
func TestGetRunFailureReasonsLeavesOutStateChanges(t *testing.T) {
	t.Parallel()

	state := &scriptedSQLState{queries: []scriptedQuery{{
		columns: []string{"message_class", "count", "last_seen", "example_run_id"},
	}}}
	s := NewAnalyticsStore(newScriptedClient(t, state), nil)
	to := time.Now()

	_, err := s.GetRunFailureReasons(context.Background(), "proj-1", to.Add(-time.Hour), to, 10)

	require.NoError(t, err)
	require.Len(t, state.statements, 1)
	assert.Contains(t, state.statements[0].sql, "event_type != 'state_changed'")
}
