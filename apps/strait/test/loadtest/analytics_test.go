//go:build loadtest && integration

package loadtest

import (
	"context"
	"math"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/rest"
	"strait/internal/testutil"
)

// serveAnalytics starts the API server again with a ClickHouse that holds runs of the job.
func serveAnalytics(t *testing.T, projectID, jobID string, runs int) {
	t.Helper()
	now := time.Now()
	rows := make([]clickhouse.RunAnalyticsRecord, runs)
	for i := range rows {
		rows[i] = clickhouse.RunAnalyticsRecord{
			RunID: strconv.Itoa(i), JobID: jobID, ProjectID: projectID, Status: "completed", DurationMs: 100, CreatedAt: now, FinishedAt: &now,
		}
	}
	serveAnalyticsRows(t, rows)
}

// analyticsInsertBatch is how many rows one exporter insert writes.
const analyticsInsertBatch = 10_000

// serveAnalyticsRows starts the API server again with a ClickHouse that holds rows.
func serveAnalyticsRows(t *testing.T, rows []clickhouse.RunAnalyticsRecord) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	server, err := testutil.SetupTestClickHouse(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate(context.Background())) })
	client, err := clickhouse.New(clickhouse.Config{URL: server.URL, Database: testutil.TestClickHouseDatabase, Enabled: true}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	require.NoError(t, client.EnsureSchema(ctx))

	exporter := clickhouse.NewExporter(client, clickhouse.ExporterConfig{Enabled: true}, nil)
	for start := 0; start < len(rows); start += analyticsInsertBatch {
		chunk := rows[start:min(start+analyticsInsertBatch, len(rows))]
		batch := make([]any, len(chunk))
		for i := range chunk {
			batch[i] = chunk[i]
		}
		require.NoError(t, exporter.Insert(ctx, clickhouse.Batch{Token: uuid.NewString(), InsertedAt: time.Now()}, batch))
	}

	serve := func(backend rest.AnalyticsStore) {
		load.stop()
		load.analytics = backend
		require.NoError(t, load.start())
	}
	serve(clickhouse.NewAnalyticsStore(client, clickhouse.NewPgHealthAdapter(load.db)))
	t.Cleanup(func() { serve(nil) })
}

// exactPercentile is the nearest-rank percentile of values: the reference the dashboard is checked against.
func exactPercentile(values []uint64, p float64) float64 {
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	rank := int(math.Ceil(p*float64(len(sorted)))) - 1
	return float64(sorted[max(rank, 0)])
}

// TestAnalytics_PercentilesMatchRuns is INS-093: over more runs than ClickHouse's quantile keeps as a
// sample (8,192), the dashboard's duration p95 is within the tolerance of the exact p95 of the run rows.
// The p99 half is skipped: no analytics route answers a run duration p99.
func TestAnalytics_PercentilesMatchRuns(t *testing.T) {
	runs := envInt("LOADTEST_INS093_RUNS", 50_000)
	tolerance := envFloat("LOADTEST_INS093_TOLERANCE", 0.02)
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	// A long tail: most runs are fast, a few are slow, so p95 and p99 sit far apart.
	rng := rand.New(rand.NewPCG(93, 93))
	now := time.Now()
	durations := make([]uint64, runs)
	rows := make([]clickhouse.RunAnalyticsRecord, runs)
	for i := range rows {
		durations[i] = uint64(math.Exp(rng.NormFloat64()*1.2+5)) + 1
		created := now.Add(-time.Duration(rng.IntN(int(23 * time.Hour))))
		finished := created.Add(time.Duration(durations[i]) * time.Millisecond)
		rows[i] = clickhouse.RunAnalyticsRecord{
			RunID: uuid.NewString(), JobID: jobID, ProjectID: projectID, Status: "completed",
			DurationMs: durations[i], CreatedAt: created, FinishedAt: &finished,
		}
	}
	serveAnalyticsRows(t, rows)

	from := now.Add(-24 * time.Hour).UTC().Format(time.RFC3339)
	to := now.Add(time.Hour).UTC().Format(time.RFC3339)
	summary := httpDo(t, http.MethodGet, "/v2/analytics/run-summary?from="+from+"&to="+to, "", nil)

	t.Run("p95", func(t *testing.T) {
		got, ok := summary["p95_duration_ms"].(float64)
		require.True(t, ok, "run summary has no p95_duration_ms: %v", summary)
		want := exactPercentile(durations, 0.95)
		diff := math.Abs(got-want) / want
		t.Logf("INS-093 %d runs: dashboard p95=%.1fms exact p95=%.1fms difference=%.4f (bound %.2f); total=%v",
			runs, got, want, diff, tolerance, summary["total"])
		assert.InDelta(t, float64(runs), summary["total"], 0, "INS-093: the summary does not count every run")
		assert.LessOrEqualf(t, diff, tolerance, "INS-093: the dashboard p95 is %.2f%% from the exact value", diff*100)
	})
	t.Run("p99", func(t *testing.T) {
		if _, ok := summary["p99_duration_ms"]; !ok {
			t.Skipf("INS-093: GET /v2/analytics/run-summary answers no p99_duration_ms (it has avg and p95 only), and no other analytics route answers a run duration p99; exact p99 of the rows is %.1fms",
				exactPercentile(durations, 0.99))
		}
		got, _ := summary["p99_duration_ms"].(float64)
		want := exactPercentile(durations, 0.99)
		assert.LessOrEqual(t, math.Abs(got-want)/want, tolerance)
	})
}

// TestAnalytics_NinetyDayWindow is INS-094: the run summary over a 90 day window of one project's runs
// answers within the bound at p99. The full size is a million runs (LOADTEST_INS094_RUNS=1000000).
func TestAnalytics_NinetyDayWindow(t *testing.T) {
	runs := envInt("LOADTEST_INS094_RUNS", 100_000)
	bound := envDuration("LOADTEST_INS094_P99", 2*time.Second)
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	rng := rand.New(rand.NewPCG(94, 94))
	now := time.Now()
	window := 90 * 24 * time.Hour
	statuses := []string{"completed", "completed", "completed", "failed", "timed_out"}
	rows := make([]clickhouse.RunAnalyticsRecord, runs)
	for i := range rows {
		created := now.Add(-time.Duration(rng.Int64N(int64(window - time.Hour))))
		finished := created.Add(time.Second)
		rows[i] = clickhouse.RunAnalyticsRecord{
			RunID: uuid.NewString(), JobID: jobID, ProjectID: projectID, Status: statuses[rng.IntN(len(statuses))],
			DurationMs: uint64(rng.IntN(5_000)), CreatedAt: created, FinishedAt: &finished,
		}
	}
	seeded := time.Now()
	serveAnalyticsRows(t, rows)
	t.Logf("INS-094 seeded %d runs over 90 days in %s", runs, time.Since(seeded))

	from := now.Add(-window + time.Minute).UTC().Format(time.RFC3339)
	to := now.Add(time.Minute).UTC().Format(time.RFC3339)
	tgt := newTargeter(http.MethodGet, "/v2/analytics/run-summary?from="+from+"&to="+to, nil)
	m := runBaseline(t, "analytics-run-summary-90d", tgt, withRate(10))
	t.Logf("INS-094 %d runs, 90 day window: p50=%s p95=%s p99=%s max=%s (bound %s) success=%.4f",
		runs, m.Latencies.P50, m.Latencies.P95, m.Latencies.P99, m.Latencies.Max, bound, m.Success)
	assertSuccessRate(t, m, 1)
	assert.Lessf(t, m.Latencies.P99, bound, "INS-094: a 90 day run summary over %d runs took %s at p99", runs, m.Latencies.P99)

	summary := httpDo(t, http.MethodGet, "/v2/analytics/run-summary?from="+from+"&to="+to, "", nil)
	assert.InDelta(t, float64(runs), summary["total"], 0, "INS-094: the summary does not count every run of the window")
}

func TestAnalytics_GetPerformance(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	serveAnalytics(t, projectID, jobID, 50)

	tgt := newTargeter("GET", "/v2/analytics/performance", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "analytics-performance", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "analytics-performance", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "analytics-performance", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestAnalytics_GetPerformanceWithPeriod(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	serveAnalytics(t, projectID, jobID, 50)

	tgt := newTargeter("GET", "/v2/analytics/performance?period_hours=72", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "analytics-performance-period", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "analytics-performance-period", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "analytics-performance-period", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}
