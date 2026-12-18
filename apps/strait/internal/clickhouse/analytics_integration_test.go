//go:build integration

package clickhouse_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The relay writes one row for each state an approval or an event wait reaches,
// and may write a row again. The queries count approvals and waits, not rows.
func TestAnalyticsCountsOnClickHouse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	server, err := testutil.SetupTestClickHouse(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate(context.WithoutCancel(ctx))) })
	client, err := clickhouse.New(clickhouse.Config{URL: server.URL, Database: testutil.TestClickHouseDatabase, Enabled: true}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	require.NoError(t, clickhouse.CreateSchema(ctx, client))

	exporter := clickhouse.NewExporter(client, clickhouse.ExporterConfig{Enabled: true}, nil)
	analytics := clickhouse.NewAnalyticsStore(client, nil)
	const project = "project-counts"
	at := time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC)

	approval := func(id, status string, decidedAfter time.Duration) clickhouse.PipelineApprovalEventRecord {
		record := clickhouse.PipelineApprovalEventRecord{
			ApprovalID: id, PipelineRunID: "run", StepRunID: "step-" + id, ProjectID: project,
			Status: status, RequestedAt: at,
		}
		if decidedAfter > 0 {
			decided := at.Add(decidedAfter)
			record.ApprovedAt = &decided
		}
		return record
	}
	wait := func(id, status string) clickhouse.EventTriggerEventRecord {
		return clickhouse.EventTriggerEventRecord{
			TriggerID: id, EventKey: "key-" + id, ProjectID: project, SourceType: "pipeline_step",
			Status: status, CreatedAt: at,
		}
	}
	insertRows(t, ctx, exporter, []any{
		approval("approved", "pending", 0),
		approval("approved", "approved", 30*time.Second),
		approval("approved", "approved", 30*time.Second),
		approval("timed-out", "pending", 0),
		approval("timed-out", "timed_out", 0),
		approval("rejected", "pending", 0),
		approval("rejected", "rejected", time.Minute),
		approval("open", "pending", 0),
		approval("open", "pending", 0),
		wait("received", "waiting"),
		wait("received", "received"),
		wait("expired", "waiting"),
		wait("expired", "waiting"),
		wait("expired", "timed_out"),
	})

	t.Run("PIPE-124 EVT-220 approval statistics count each approval once, in its last state", func(t *testing.T) {
		stats, err := analytics.GetApprovalStats(ctx, project, at.Add(-time.Hour), at.Add(time.Hour))
		require.NoError(t, err)
		assert.Equal(t, 4, stats.TotalRequested)
		assert.Equal(t, 1, stats.TotalApproved)
		assert.Equal(t, 1, stats.TotalTimedOut)
		assert.Equal(t, 1, stats.TotalPending)
		assert.InDelta(t, 30, stats.AvgApprovalTimeSecs, 0.001)
	})

	t.Run("EVT-220 a project with no approvals has zero statistics", func(t *testing.T) {
		stats, err := analytics.GetApprovalStats(ctx, "project-empty", at.Add(-time.Hour), at.Add(time.Hour))
		require.NoError(t, err)
		assert.Zero(t, *stats)
	})

	t.Run("EVT-220 event volume counts each wait once as created", func(t *testing.T) {
		volume, err := analytics.GetEventVolume(ctx, project, at.Add(-time.Hour), at.Add(time.Hour), "day")
		require.NoError(t, err)
		require.Len(t, volume, 1)
		assert.Equal(t, 2, volume[0].Created)
		assert.Equal(t, 1, volume[0].Received)
		assert.Equal(t, 1, volume[0].TimedOut)
	})
	t.Run("INS-012 a project with no received waits has zero latency", func(t *testing.T) {
		stats, err := analytics.GetEventLatency(ctx, "project-empty", at.Add(-time.Hour), at.Add(time.Hour))
		require.NoError(t, err)
		assert.Zero(t, *stats)
	})

	t.Run("INS-012 INS-090 a received wait written twice counts once toward latency", func(t *testing.T) {
		received := func(id string, waited time.Duration) clickhouse.EventTriggerEventRecord {
			return clickhouse.EventTriggerEventRecord{
				TriggerID: id, EventKey: "key-" + id, ProjectID: "project-latency", SourceType: "pipeline_step",
				Status: "received", WaitDurationMs: uint64(waited.Milliseconds()), CreatedAt: at,
			}
		}
		insertRows(t, ctx, exporter, []any{
			received("quick", time.Second),
			received("quick", time.Second),
			received("slow", 3*time.Second),
		})

		stats, err := analytics.GetEventLatency(ctx, "project-latency", at.Add(-time.Hour), at.Add(time.Hour))
		require.NoError(t, err)
		assert.Equal(t, 2, stats.Count)
		assert.InDelta(t, 2000, stats.AvgMs, 0.001)
		assert.InDelta(t, 2000, stats.P50Ms, 0.001)
	})
}

// A project with nothing exported has numbers in every answer. ClickHouse
// averages and takes quantiles of no rows as NaN, which coalesce keeps and a
// JSON response cannot carry.
func TestAnalyticsOfNothingOnClickHouse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	server, err := testutil.SetupTestClickHouse(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate(context.WithoutCancel(ctx))) })
	client, err := clickhouse.New(clickhouse.Config{URL: server.URL, Database: testutil.TestClickHouseDatabase, Enabled: true}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	require.NoError(t, clickhouse.CreateSchema(ctx, client))

	a := clickhouse.NewAnalyticsStore(client, nil)
	const project, id, limit, bucket = "project-nothing", "nothing", 10, "hour"
	to := time.Now().UTC()
	from := to.Add(-48 * time.Hour)

	t.Run("INS-001 INS-026 performance has a zero health summary", func(t *testing.T) {
		got, err := a.GetPerformanceAnalytics(ctx, project, 24)
		require.NoError(t, err)
		assert.Zero(t, got.HealthSummary.SuccessRate)
		assert.Zero(t, got.HealthSummary.AvgDurationSecs)
		assert.Empty(t, got.SlowestJobs)
	})
	t.Run("INS-026 the run summary is zero", func(t *testing.T) {
		got, err := a.GetRunSummary(ctx, project, from, to)
		require.NoError(t, err)
		assert.Equal(t, &store.RunSummary{}, got)
	})
	t.Run("INS-026 the pipeline summary is zero", func(t *testing.T) {
		got, err := a.GetPipelineSummary(ctx, project, from, to)
		require.NoError(t, err)
		assert.Equal(t, &store.PipelineSummary{}, got)
	})
	t.Run("INS-013 INS-026 the cost forecast of no history is zero", func(t *testing.T) {
		got, err := a.GetCostForecast(ctx, project, from, to)
		require.NoError(t, err)
		assert.Equal(t, &store.CostForecast{}, got)
	})

	// Every query, so that a new average or ratio cannot answer with NaN.
	for name, query := range everyRead(ctx, a, project, id, from, to, limit, bucket) {
		t.Run("INS-026 "+name+" of nothing can be written as JSON", func(t *testing.T) {
			got, err := query()
			require.NoError(t, err)
			_, err = json.Marshal(got)
			assert.NoError(t, err)
		})
	}
}

// everyRead is every read of the store, by name. id names the job and the pipeline of the reads that take one.
func everyRead(ctx context.Context, a *clickhouse.AnalyticsStore, project, id string, from, to time.Time, limit int, bucket string) map[string]func() (any, error) {
	return map[string]func() (any, error){
		"performance":      func() (any, error) { return a.GetPerformanceAnalytics(ctx, project, 24) },
		"cost":             func() (any, error) { return a.GetCostAnalytics(ctx, project, from, to) },
		"cost trends":      func() (any, error) { return a.GetCostTrends(ctx, project, from, to) },
		"top costs":        func() (any, error) { return a.GetTopCosts(ctx, project, from, to, limit) },
		"cost outliers":    func() (any, error) { return a.GetCostOutliers(ctx, project, from, to, 2) },
		"cost forecast":    func() (any, error) { return a.GetCostForecast(ctx, project, from, to) },
		"cost by trigger":  func() (any, error) { return a.GetCostByTrigger(ctx, project, from, to) },
		"approvals":        func() (any, error) { return a.GetApprovalStats(ctx, project, from, to) },
		"run timeline":     func() (any, error) { return a.GetRunTimeline(ctx, project, from, to, bucket) },
		"run durations":    func() (any, error) { return a.GetRunDurationDistribution(ctx, project, from, to) },
		"failure reasons":  func() (any, error) { return a.GetRunFailureReasons(ctx, project, from, to, limit) },
		"run summary":      func() (any, error) { return a.GetRunSummary(ctx, project, from, to) },
		"runs by trigger":  func() (any, error) { return a.GetRunsByTrigger(ctx, project, from, to) },
		"runs by version":  func() (any, error) { return a.GetRunsByVersion(ctx, project, id, from, to) },
		"job history":      func() (any, error) { return a.GetJobHistory(ctx, project, id, from, to, bucket) },
		"job comparison":   func() (any, error) { return a.GetJobComparison(ctx, project, []string{id}, from, to) },
		"job reliability":  func() (any, error) { return a.GetJobReliability(ctx, project, from, to, limit) },
		"job cost ranking": func() (any, error) { return a.GetJobCostRanking(ctx, project, from, to, limit) },
		"top failing jobs": func() (any, error) { return a.GetTopFailingJobs(ctx, project, from, to, limit) },
		"tag summary":      func() (any, error) { return a.GetTagSummary(ctx, project, from, to, limit) },
		"top failing tags": func() (any, error) { return a.GetTopFailingTags(ctx, project, from, to, limit) },
		"tag cost":         func() (any, error) { return a.GetTagCost(ctx, project, from, to, limit) },
		"step durations":   func() (any, error) { return a.GetPipelineStepDurations(ctx, project, id, from, to) },
		"completion rates": func() (any, error) { return a.GetPipelineCompletionRates(ctx, project, from, to, bucket) },
		"pipeline summary": func() (any, error) { return a.GetPipelineSummary(ctx, project, from, to) },
		"webhook stats":    func() (any, error) { return a.GetWebhookDeliveryStats(ctx, project, from, to) },
		"webhook health":   func() (any, error) { return a.GetWebhookEndpointHealth(ctx, project, from, to, bucket) },
		"failing webhooks": func() (any, error) { return a.GetTopFailingWebhooks(ctx, project, from, to, limit) },
		"event volume":     func() (any, error) { return a.GetEventVolume(ctx, project, from, to, bucket) },
		"event latency":    func() (any, error) { return a.GetEventLatency(ctx, project, from, to) },
	}
}

// The queries that name a job by its slug and the ones that group by tag read
// a joined table and an array join. They have to be accepted by ClickHouse and
// answer with the rows written, not only with zeros.
func TestAnalyticsOfRunsWithTagsAndJobsOnClickHouse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	server, err := testutil.SetupTestClickHouse(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate(context.WithoutCancel(ctx))) })
	client, err := clickhouse.New(clickhouse.Config{URL: server.URL, Database: testutil.TestClickHouseDatabase, Enabled: true}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	require.NoError(t, clickhouse.CreateSchema(ctx, client))

	exporter := clickhouse.NewExporter(client, clickhouse.ExporterConfig{Enabled: true}, nil)
	a := clickhouse.NewAnalyticsStore(client, nil)
	const project = "project-tags"
	now := time.Now().UTC()
	run := func(id, status string, durationMs uint64, cost int64) clickhouse.RunAnalyticsRecord {
		return clickhouse.RunAnalyticsRecord{
			RunID: id, JobID: "job-1", ProjectID: project, Status: status, DurationMs: durationMs,
			ComputeCostMicrousd: cost, CostMicrousd: cost, Tags: `{"team":"billing"}`,
			CreatedAt: now.Add(-time.Hour),
		}
	}
	require.NoError(t, client.Exec(ctx, `INSERT INTO job_metadata (job_id, project_id, slug) VALUES (?, ?, ?)`, "job-1", project, "nightly-sync"))
	records := make([]any, 0, 6)
	for i := range 6 {
		status := "completed"
		if i < 2 {
			status = "failed"
		}
		records = append(records, run("run-"+string(rune('a'+i)), status, 2000, 500))
	}
	insertRows(t, ctx, exporter, records)
	from, to := now.Add(-24*time.Hour), now.Add(time.Hour)

	t.Run("INS-026 tag summary groups the runs by tag", func(t *testing.T) {
		got, err := a.GetTagSummary(ctx, project, from, to, 10)
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, "team", got[0].TagKey)
		assert.Equal(t, "billing", got[0].TagValue)
		assert.Equal(t, 6, got[0].Total)
		assert.Equal(t, 2, got[0].Failed)
		assert.InDelta(t, 2000, got[0].AvgDurationMs, 0.001)
	})

	t.Run("INS-026 top failing tags and tag cost read the same tag", func(t *testing.T) {
		failing, err := a.GetTopFailingTags(ctx, project, from, to, 10)
		require.NoError(t, err)
		require.Len(t, failing, 1)
		assert.Equal(t, 2, failing[0].Failed)
		assert.InDelta(t, 2.0/6.0, failing[0].FailureRate, 0.001)

		cost, err := a.GetTagCost(ctx, project, from, to, 10)
		require.NoError(t, err)
		require.Len(t, cost, 1)
		assert.Equal(t, int64(3000), cost[0].TotalCost)
	})

	t.Run("INS-026 job cost ranking names the job by its slug", func(t *testing.T) {
		got, err := a.GetJobCostRanking(ctx, project, from, to, 10)
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, "nightly-sync", got[0].Slug)
		assert.Equal(t, 6, got[0].RunCount)
		assert.InDelta(t, 500, got[0].AvgCostPerRun, 0.001)
	})
}
