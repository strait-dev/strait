//go:build integration

package clickhouse_test

import (
	"context"
	"encoding/json"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/netfault"
	"strait/internal/testutil/tasks"
)

// readFixture is a ClickHouse server, a client next to it, and a proxy a test can break.
type readFixture struct {
	batchFixture
	proxy *netfault.Proxy
	// connect makes another client behind the proxy, which has not asked the server anything.
	connect func(t *testing.T) *clickhouse.Client
}

func newReadFixture(t *testing.T, ctx context.Context) readFixture {
	t.Helper()
	server, err := testutil.SetupTestClickHouse(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate(context.WithoutCancel(ctx))) })
	direct, err := url.Parse(server.URL)
	require.NoError(t, err)
	proxy, err := netfault.New(direct.Host)
	require.NoError(t, err)
	t.Cleanup(proxy.Close)
	connect := func(t *testing.T, host string) *clickhouse.Client {
		t.Helper()
		address := *direct
		address.Host = host
		client, err := clickhouse.New(clickhouse.Config{URL: address.String(), Database: testutil.TestClickHouseDatabase, Enabled: true}, nil)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, client.Close()) })
		return client
	}
	client := connect(t, direct.Host)
	return readFixture{
		batchFixture: batchFixture{
			client:   client,
			exporter: clickhouse.NewExporter(client, clickhouse.ExporterConfig{Enabled: true}, nil),
		},
		proxy:   proxy,
		connect: func(t *testing.T) *clickhouse.Client { t.Helper(); return connect(t, proxy.Addr()) },
	}
}

// A daily table that an earlier release made still has the average column, and its view the query that wrote it.
func TestINS089_AStartRepairsTheDailyTablesOfAnEarlierRelease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	f := newReadFixture(t, ctx)
	f.exec(t, ctx, clickhouse.RunAnalyticsTable)
	f.exec(t, ctx, `CREATE TABLE run_stats_daily (project_id String, job_id String, day Date, total UInt64, completed UInt64, failed UInt64,
		timed_out UInt64, avg_duration_ms Float64, total_cost_microusd Int64, inserted_at DateTime64(3) DEFAULT now64(3))
		ENGINE = SummingMergeTree((total, completed, failed, timed_out, total_cost_microusd))
		PARTITION BY toYYYYMM(day) ORDER BY (project_id, job_id, day) TTL day + INTERVAL 365 DAY`)
	f.exec(t, ctx, `CREATE MATERIALIZED VIEW run_stats_daily_mv TO run_stats_daily AS SELECT project_id, job_id, toDate(created_at) AS day,
		count() AS total, countIf(status = 'completed') AS completed, countIf(status = 'failed') AS failed, countIf(status = 'timed_out') AS timed_out,
		avg(duration_ms) AS avg_duration_ms, sum(cost_microusd) AS total_cost_microusd FROM run_analytics GROUP BY project_id, job_id, day`)
	f.exec(t, ctx, `ALTER TABLE run_stats_daily MODIFY SETTING non_replicated_deduplication_window = 100`)
	f.exec(t, ctx, `ALTER TABLE run_analytics MODIFY SETTING non_replicated_deduplication_window = 100`)
	row := func() []any {
		return []any{clickhouse.RunAnalyticsRecord{RunID: uuid.NewString(), JobID: "job", ProjectID: "old", Status: "completed", CreatedAt: time.Now()}}
	}
	// An insert before the repair, by a client that thinks its schema is there.
	before := time.Now()
	f.exec(t, ctx, `INSERT INTO run_analytics (run_id, job_id, project_id, status, created_at) VALUES ('first', 'job', 'old', 'completed', now64(3))`)

	require.NoError(t, clickhouse.CreateSchema(ctx, f.client))
	require.NoError(t, clickhouse.CreateSchema(ctx, f.client), "a second start changes nothing")

	assert.Zero(t, f.count(t, ctx, `SELECT count() FROM system.columns WHERE database = currentDatabase() AND name = 'avg_duration_ms'`))
	batch, rows := batchOf(before), row()
	for range 2 {
		require.NoError(t, f.exporter.Insert(ctx, batch, rows))
	}
	assert.Equal(t, 2, f.count(t, ctx, `SELECT sum(total) FROM run_stats_daily WHERE project_id = 'old'`), "old rows stay, and a batch sent again counts once")
}

func TestAnalyticsReadsOnClickHouse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	f := newReadFixture(t, ctx)
	require.NoError(t, clickhouse.CreateSchema(ctx, f.client))
	a := clickhouse.NewAnalyticsStore(f.client, nil)
	today := time.Now().UTC().Truncate(24 * time.Hour)

	t.Run("INS-091 a time keeps its milliseconds in every column and in the bounds of a read", func(t *testing.T) {
		at := today.Add(-12*time.Hour + 123*time.Millisecond)
		ended := at.Add(456 * time.Millisecond)
		insertRows(t, ctx, f.exporter, []any{clickhouse.RunAnalyticsRecord{
			RunID: "exact", JobID: "job", ProjectID: "exact", Status: "completed",
			CreatedAt: at, StartedAt: &at, FinishedAt: &ended,
		}})

		row, err := f.client.QueryRow(ctx, `SELECT created_at, started_at, finished_at FROM run_analytics WHERE run_id = 'exact'`)
		require.NoError(t, err)
		var created, started, finished time.Time
		require.NoError(t, row.Scan(&created, &started, &finished))
		assert.WithinDuration(t, at, created, 0)
		assert.WithinDuration(t, at, started, 0)
		assert.WithinDuration(t, ended, finished, 0)

		for _, tc := range []struct {
			from, to time.Time
			want     int
		}{
			{at, at.Add(time.Millisecond), 1},
			{at.Add(time.Millisecond), at.Add(time.Second), 0},
			{at.Add(-time.Second), at, 0},
		} {
			got, err := a.GetRunSummary(ctx, "exact", tc.from, tc.to)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got.Total, "%s to %s", tc.from, tc.to)
		}
	})

	t.Run("INS-089 the daily tables answer for whole days and the rows for the edges", func(t *testing.T) {
		const project = "daily"
		run := func(at time.Time, status string) any {
			return clickhouse.RunAnalyticsRecord{
				RunID: uuid.NewString(), JobID: "job", ProjectID: project, Status: status, CreatedAt: at,
				ComputeCostMicrousd: 20, CostMicrousd: 7,
			}
		}
		from, to := today.Add(-72*time.Hour+6*time.Hour), today.Add(6*time.Hour)
		insertRows(t, ctx, f.exporter, []any{
			run(from.Add(-time.Millisecond), "completed"), // before the window
			run(from, "completed"),
			run(today.Add(-48*time.Hour), "completed"),
			run(today.Add(-48*time.Hour), "failed"),
			run(today.Add(-time.Millisecond), "timed_out"),
			run(today, "canceled"),
			run(to, "completed"), // after the window
		})
		day := func(ago int) string { return today.AddDate(0, 0, -ago).Format(time.RFC3339) }
		wantRuns := []store.RunTimelineBucket{
			{Period: day(3), Completed: 1, Total: 1},
			{Period: day(2), Completed: 1, Failed: 1, Total: 2},
			{Period: day(1), TimedOut: 1, Total: 1},
			{Period: day(0), Total: 1},
		}
		wantCost := []store.CostTrendPoint{
			{Period: day(3), SpendMicrousd: 20, ReportedCostMicrousd: 7, RunCount: 1},
			{Period: day(2), SpendMicrousd: 40, ReportedCostMicrousd: 14, RunCount: 2},
			{Period: day(1), SpendMicrousd: 20, ReportedCostMicrousd: 7, RunCount: 1},
			{Period: day(0), SpendMicrousd: 20, ReportedCostMicrousd: 7, RunCount: 1},
		}
		check := func(t *testing.T) {
			t.Helper()
			runs, err := a.GetRunTimeline(ctx, project, from, to, "day")
			require.NoError(t, err)
			assert.Equal(t, wantRuns, runs)
			costs, err := a.GetCostTrends(ctx, project, from, to)
			require.NoError(t, err)
			assert.Equal(t, wantCost, costs)
			forecast, err := a.GetCostForecast(ctx, project, from, to)
			require.NoError(t, err)
			assert.InDelta(t, 25, forecast.DailyRate, 0.001)
		}
		check(t)

		// The totals agree with the rows, which the cost page also reads.
		total, err := a.GetCostAnalytics(ctx, project, from, to)
		require.NoError(t, err)
		assert.Equal(t, int64(100), total.TotalSpendMicrousd)
		assert.Equal(t, int64(35), total.ReportedCostMicrousd)
		assert.Equal(t, 5, total.RunCount)

		// The whole days do not need their rows, and the edges do not need the daily tables.
		f.exec(t, ctx, `OPTIMIZE TABLE run_stats_daily FINAL`)
		f.exec(t, ctx, `ALTER TABLE run_analytics DELETE WHERE project_id = 'daily' AND created_at >= toStartOfDay(now('UTC') - INTERVAL 2 DAY, 'UTC') AND created_at < toStartOfDay(now('UTC'), 'UTC') SETTINGS mutations_sync = 1`)
		f.exec(t, ctx, `ALTER TABLE run_stats_daily DELETE WHERE project_id = 'daily' AND day IN (toDate(now('UTC')), toDate(now('UTC')) - 3) SETTINGS mutations_sync = 1`)
		check(t)
	})

	t.Run("INS-123 a dead letter counts as a failed run in every report", func(t *testing.T) {
		const project, job = "dead", "dead-job"
		from, to := today.Add(-72*time.Hour), today.Add(6*time.Hour)
		records := []any{}
		for _, at := range []time.Time{today.Add(-36 * time.Hour), today.Add(time.Hour)} { // a whole day and the edge
			for _, status := range []string{"completed", "failed", "dead_letter", "dead_letter", "timed_out"} {
				records = append(records, clickhouse.RunAnalyticsRecord{
					RunID: uuid.NewString(), JobID: job, ProjectID: project, Status: status, TriggeredBy: "api", Tags: `{"team":"a"}`,
					JobVersionID: "v1", DurationMs: 1000, CreatedAt: at,
				})
			}
		}
		insertRows(t, ctx, f.exporter, records)

		days, err := a.GetRunTimeline(ctx, project, from, to, "day")
		require.NoError(t, err)
		bucket := func(at time.Time) store.RunTimelineBucket {
			return store.RunTimelineBucket{Period: at.Format(time.RFC3339), Completed: 1, Failed: 3, TimedOut: 1, Total: 5}
		}
		assert.Equal(t, []store.RunTimelineBucket{bucket(today.Add(-48 * time.Hour)), bucket(today)}, days)
		hours, err := a.GetRunTimeline(ctx, project, from, to, "hour")
		require.NoError(t, err)
		assert.Equal(t, []store.RunTimelineBucket{bucket(today.Add(-36 * time.Hour)), bucket(today.Add(time.Hour))}, hours)

		summary, err := a.GetRunSummary(ctx, project, from, to)
		require.NoError(t, err)
		assert.Equal(t, []int{10, 2, 6, 2}, []int{summary.Total, summary.Completed, summary.Failed, summary.TimedOut})

		performance, err := a.GetPerformanceAnalytics(ctx, project, 96)
		require.NoError(t, err)
		assert.Equal(t, 6, performance.Throughput.Failed)
		require.Len(t, performance.SlowestJobs, 1)
		assert.Equal(t, 6, performance.SlowestJobs[0].FailedRuns)

		triggers, err := a.GetRunsByTrigger(ctx, project, from, to)
		require.NoError(t, err)
		require.Len(t, triggers, 1)
		assert.Equal(t, 6, triggers[0].Failed)
		history, err := a.GetJobHistory(ctx, project, job, from, to, "day")
		require.NoError(t, err)
		require.Len(t, history, 2)
		assert.Equal(t, []int{3, 3}, []int{history[0].Failed, history[1].Failed})
		reliability, err := a.GetJobReliability(ctx, project, from, to, 10)
		require.NoError(t, err)
		require.Len(t, reliability, 1)
		assert.Equal(t, 6, reliability[0].Failed)
		versions, err := a.GetRunsByVersion(ctx, project, job, from, to)
		require.NoError(t, err)
		require.Len(t, versions, 1)
		assert.Equal(t, 6, versions[0].Failed)
		jobs, err := a.GetTopFailingJobs(ctx, project, from, to, 10)
		require.NoError(t, err)
		require.Len(t, jobs, 1)
		assert.Equal(t, 6, jobs[0].FailedCount)
		assert.InDelta(t, 0.6, jobs[0].FailureRate, 0.001)
		tags, err := a.GetTagSummary(ctx, project, from, to, 10)
		require.NoError(t, err)
		require.Len(t, tags, 1)
		assert.Equal(t, 6, tags[0].Failed)
		failing, err := a.GetTopFailingTags(ctx, project, from, to, 10)
		require.NoError(t, err)
		require.Len(t, failing, 1)
		assert.Equal(t, 6, failing[0].Failed)
		assert.InDelta(t, 0.6, failing[0].FailureRate, 0.001)
	})

	t.Run("INS-005 INS-029 INS-032 every read stays in its project and answers the same twice", func(t *testing.T) {
		const mine, theirs = "mine", "theirs"
		at := today.Add(-36 * time.Hour)
		for _, project := range []string{mine, theirs} {
			ended := at.Add(time.Minute)
			records := []any{}
			for i := range 12 {
				cost := int64(10)
				if i == 0 {
					cost = 100_000 // an outlier
				}
				status := "completed"
				if i%2 == 0 {
					status = "failed"
				}
				records = append(
					records,
					clickhouse.RunAnalyticsRecord{
						RunID: project + "-run-" + uuid.NewString(), JobID: project + "-job", ProjectID: project, Status: status, TriggeredBy: project + "-trigger",
						Tags: `{"team":"` + project + `-tag"}`, JobVersionID: project + "-version", DurationMs: 1000, ComputeCostMicrousd: cost, CostMicrousd: cost,
						CreatedAt: at, StartedAt: &at, FinishedAt: &ended,
					},
					clickhouse.RunEventRecord{
						EventID: uuid.NewString(), RunID: project + "-run", ProjectID: project, JobID: project + "-job", EventType: "error", Level: "error",
						Message: "error", CreatedAt: at,
					},
					clickhouse.PipelineRunAnalyticsRecord{
						PipelineRunID: uuid.NewString(), PipelineID: project + "-job", ProjectID: project, Status: status, DurationMs: 1000,
						StepCount: 1, CreatedAt: at, StartedAt: &at, FinishedAt: &ended,
					},
					clickhouse.PipelineStepAnalyticsRecord{
						StepRunID: uuid.NewString(), PipelineRunID: project + "-run", PipelineID: project + "-job", ProjectID: project, StepRef: project + "-step",
						Status: status, DurationMs: 1000, CreatedAt: at, StartedAt: &at, FinishedAt: &ended,
					},
					clickhouse.PipelineApprovalEventRecord{
						ApprovalID: uuid.NewString(), PipelineRunID: project + "-run", StepRunID: uuid.NewString(), ProjectID: project, Status: "approved",
						RequestedAt: at, ApprovedAt: &ended,
					},
					clickhouse.EventTriggerEventRecord{
						TriggerID: uuid.NewString(), EventKey: project + "-key", ProjectID: project, SourceType: "pipeline_step", Status: "received",
						WaitDurationMs: 1000, CreatedAt: at, ReceivedAt: &ended,
					},
				)
				require.NoError(t, f.client.Exec(ctx, `INSERT INTO webhook_delivery_events
					(delivery_id, project_id, webhook_host, status, attempts, last_status_code, duration_ms, event_type, created_at)
					VALUES (?, ?, ?, ?, 1, 500, 10, 'run.failed', ?)`,
					uuid.NewString(), project, "https://"+project+".example.com", map[bool]string{true: "failed", false: "delivered"}[i%2 == 0], at))
			}
			require.NoError(t, f.client.Exec(ctx, `INSERT INTO job_metadata (job_id, project_id, slug) VALUES (?, ?, ?)`, project+"-job", project, project+"-slug"))
			insertRows(t, ctx, f.exporter, records)
		}
		from, to := today.Add(-72*time.Hour), today.Add(time.Hour)
		answer := func(t *testing.T, project, id, name string) string {
			t.Helper()
			got, err := everyRead(ctx, a, project, id, from, to, 100, "day")[name]()
			require.NoError(t, err)
			text, err := json.Marshal(got)
			require.NoError(t, err)
			return string(text)
		}
		byID := map[string]bool{"runs by version": true, "job history": true, "job comparison": true, "step durations": true}
		// The counts of the rows the reads would fold into mine if they read both projects.
		for name := range everyRead(ctx, a, mine, mine+"-job", from, to, 100, "day") {
			t.Run(name, func(t *testing.T) {
				nothing := answer(t, "nobody", "nothing", name)
				first := answer(t, mine, mine+"-job", name)
				if name != "performance" || first != nothing { // performance reads the last day only
					assert.NotEqual(t, nothing, first, "the read has rows to answer with")
				}
				assert.NotContains(t, first, theirs)
				assert.Equal(t, first, answer(t, mine, mine+"-job", name), "INS-032 a second read answers the same")
				if byID[name] {
					assert.Equal(t, answer(t, mine, "nothing", name), answer(t, mine, theirs+"-job", name),
						"the id of another project answers as one that does not exist")
				}
			})
		}

		// Rows of the other project change nothing in the answers of this one.
		before := map[string]string{}
		for name := range everyRead(ctx, a, mine, mine+"-job", from, to, 100, "day") {
			before[name] = answer(t, mine, mine+"-job", name)
		}
		for _, table := range []string{
			"run_analytics", "run_events", "pipeline_run_analytics", "pipeline_step_analytics", "pipeline_approval_events",
			"event_trigger_events", "webhook_delivery_events", "run_stats_daily", "cost_daily", "job_metadata",
		} {
			rows := `SELECT count() FROM ` + table + ` WHERE project_id = ?`
			require.Positive(t, f.count(t, ctx, rows, theirs), table)
			own := f.count(t, ctx, rows, mine)
			f.exec(t, ctx, `ALTER TABLE `+table+` DELETE WHERE project_id = 'theirs' SETTINGS mutations_sync = 1`)
			assert.Equal(t, own, f.count(t, ctx, rows, mine), "INS-032 the reads wrote nothing to %s", table)
		}
		for name, want := range before {
			assert.Equal(t, want, answer(t, mine, mine+"-job", name), name)
		}
	})

	t.Run("INS-003 INS-004 INS-005 INS-006 INS-007 INS-008 INS-009 INS-010 INS-011 the grouped reads answer with the rows", func(t *testing.T) {
		const project, job = "mine", "mine-job"
		from, to := today.Add(-72*time.Hour), today.Add(time.Hour)
		day := today.AddDate(0, 0, -2).Format(time.RFC3339)
		reads := everyRead(ctx, a, project, job, from, to, 100, "day")
		const spent = int64(100_000 + 11*10)
		for name, want := range map[string]any{
			"run timeline": []store.RunTimelineBucket{{Period: day, Completed: 6, Failed: 6, Total: 12}},
			"run summary": &store.RunSummary{
				Total: 12, Completed: 6, Failed: 6, SuccessRate: 0.5, AvgDurationMs: 1000, P95DurationMs: 1000,
				P99DurationMs: 1000,
			},
			"job history":      []store.JobHistoryBucket{{Period: day, Completed: 6, Failed: 6, AvgDurationMs: 1000, P95DurationMs: 1000}},
			"completion rates": []store.PipelineCompletionBucket{{Period: day, Completed: 6, Failed: 6}},
			"cost by trigger":  []store.CostByTrigger{{Trigger: "mine-trigger", Cost: spent, RunCount: 12, Pct: 100}},
			"tag cost":         []store.TagCost{{TagKey: "team", TagValue: "mine-tag", TotalCost: spent, RunCount: 12}},
			"top costs":        []store.TopCostItem{{ID: job, Name: "mine-slug", ItemType: "job", CostMicrousd: spent, RunCount: 12}},
		} {
			got, err := reads[name]()
			require.NoError(t, err, name)
			assert.Empty(t, cmp.Diff(want, got, cmpopts.EquateApprox(0, 0.001)), name)
		}
	})

	t.Run("INS-121 INS-122 jobs rank by what their runs were charged, and an outlier is a run far above its job", func(t *testing.T) {
		const project = "ranking"
		at := today.Add(-12 * time.Hour)
		run := func(id, project, job string, charged, reported int64) any {
			return clickhouse.RunAnalyticsRecord{
				RunID: id, JobID: job, ProjectID: project, Status: "completed", CreatedAt: at, ComputeCostMicrousd: charged, CostMicrousd: reported,
			}
		}
		records := []any{run("s1", project, "steady", 5000, 0), run("s2", project, "steady", 5000, 0), run("spike", project, "spiky", 1000, 1_000_000)}
		for i := range 5 {
			id := strconv.Itoa(i)
			records = append(records, run("low"+id, project, "spiky", 100, 0), run("other"+id, "ranking-other", "spiky", 100, 0))
		}
		insertRows(t, ctx, f.exporter, append(records, run("other-spike", "ranking-other", "spiky", 1_000_000, 0)))
		from, to := at.Add(-time.Hour), at.Add(time.Hour)

		top, err := a.GetTopCosts(ctx, project, from, to, 10)
		require.NoError(t, err)
		require.Len(t, top, 2)
		assert.Equal(t, [2]int64{10_000, 1500}, [2]int64{top[0].CostMicrousd, top[1].CostMicrousd})
		assert.Equal(t, [2]string{"steady", "spiky"}, [2]string{top[0].ID, top[1].ID})
		first, err := a.GetTopCosts(ctx, project, from, to, 1)
		require.NoError(t, err)
		assert.Equal(t, top[:1], first)
		later, err := a.GetTopCosts(ctx, project, to, to.Add(time.Hour), 10)
		require.NoError(t, err)
		assert.Empty(t, later)

		outliers, err := a.GetCostOutliers(ctx, project, from, to, 2)
		require.NoError(t, err)
		require.Len(t, outliers, 1)
		assert.Equal(t, "spike", outliers[0].RunID)
		assert.EqualValues(t, 1000, outliers[0].CostMicrousd)
		assert.InDelta(t, 250, outliers[0].AvgCostMicrousd, 0.001)
		assert.InDelta(t, 335.41, outliers[0].StddevMicrousd, 0.01)
		assert.InDelta(t, 2.236, outliers[0].DeviationsAbove, 0.001)
		none, err := a.GetCostOutliers(ctx, project, from, to, 3)
		require.NoError(t, err)
		assert.Empty(t, none)
	})

	t.Run("INS-025 a server that goes silent ends every kind of read with a typed timeout", func(t *testing.T) {
		client := f.connect(t)
		slow := clickhouse.NewAnalyticsStore(client, nil).WithReadTimeout(500 * time.Millisecond)
		_, err := slow.GetRunSummary(ctx, "exact", today.Add(-time.Hour), today)
		require.NoError(t, err)

		f.proxy.Blackhole()
		t.Cleanup(f.proxy.Heal)
		reads := tasks.New(t)
		for name, read := range everyRead(ctx, slow, "exact", "job", today.Add(-time.Hour), today, 10, "hour") {
			reads.Go(func() {
				began := time.Now()
				_, err := read()
				assert.ErrorIs(t, err, clickhouse.ErrQueryTimeout, name)
				// A read that has to connect first is bounded by the dial timeout, which is under the limit of a real read.
				assert.Less(t, time.Since(began), 7*time.Second, name)
			})
		}
		reads.Wait()
		f.proxy.Heal()
		_, err = slow.GetRunSummary(ctx, "exact", today.Add(-time.Hour), today)
		require.NoError(t, err, "the next read answers once the server does")
	})

	t.Run("INS-025 a query that works for too long is stopped, and its caller is told", func(t *testing.T) {
		slow := clickhouse.NewAnalyticsStore(f.client, nil).WithReadTimeout(500 * time.Millisecond)
		insertRows(t, ctx, f.exporter, []any{clickhouse.RunAnalyticsRecord{RunID: "slow", JobID: "job", ProjectID: "slow", Status: "completed", CreatedAt: today}})
		f.exec(t, ctx, `ALTER TABLE run_analytics RENAME COLUMN duration_ms TO duration_stored`)
		f.exec(t, ctx, `ALTER TABLE run_analytics ADD COLUMN duration_ms UInt64 ALIAS sleepEachRow(3)`)
		t.Cleanup(func() {
			f.exec(t, ctx, `ALTER TABLE run_analytics DROP COLUMN duration_ms`)
			f.exec(t, ctx, `ALTER TABLE run_analytics RENAME COLUMN duration_stored TO duration_ms`)
		})
		began := time.Now()
		_, err := slow.GetRunSummary(ctx, "slow", today.Add(-time.Hour), today.Add(time.Hour))
		require.ErrorIs(t, err, clickhouse.ErrQueryTimeout)
		assert.Less(t, time.Since(began), 2500*time.Millisecond)

		left, stop := context.WithTimeout(ctx, 100*time.Millisecond)
		defer stop()
		gone, leave := context.WithCancel(left)
		leave()
		_, err = slow.GetRunSummary(gone, "slow", today.Add(-time.Hour), today.Add(time.Hour))
		require.ErrorIs(t, err, context.Canceled)
		assert.NotErrorIs(t, err, clickhouse.ErrQueryTimeout, "a caller that left is no slow query")
	})

	t.Run("INS-092 a store made while the server is down says so, and reads once it is up", func(t *testing.T) {
		f.proxy.Refuse()
		t.Cleanup(f.proxy.Heal)
		late := clickhouse.NewAnalyticsStore(f.connect(t), nil)
		for name, read := range everyRead(ctx, late, "exact", "job", today.Add(-24*time.Hour), today, 10, "hour") {
			_, err := read()
			require.ErrorIs(t, err, clickhouse.ErrUnavailable, name)
		}
		f.proxy.Heal()
		got, err := late.GetRunSummary(ctx, "exact", today.Add(-24*time.Hour), today)
		require.NoError(t, err)
		assert.Equal(t, 1, got.Total)
	})
}
