//go:build loadtest && integration

package loadtest

import (
	"context"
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
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	server, err := testutil.SetupTestClickHouse(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate(context.Background())) })
	client, err := clickhouse.New(clickhouse.Config{URL: server.URL, Database: testutil.TestClickHouseDatabase, Enabled: true}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	require.NoError(t, client.EnsureSchema(ctx))

	now := time.Now()
	rows := make([]any, runs)
	for i := range rows {
		rows[i] = clickhouse.RunAnalyticsRecord{
			RunID: strconv.Itoa(i), JobID: jobID, ProjectID: projectID, Status: "completed", DurationMs: 100, CreatedAt: now, FinishedAt: &now,
		}
	}
	exporter := clickhouse.NewExporter(client, clickhouse.ExporterConfig{Enabled: true}, nil)
	require.NoError(t, exporter.Insert(ctx, clickhouse.Batch{Token: uuid.NewString(), InsertedAt: now}, rows))

	serve := func(backend rest.AnalyticsStore) {
		load.stop()
		load.analytics = backend
		require.NoError(t, load.start())
	}
	serve(clickhouse.NewAnalyticsStore(client, clickhouse.NewPgHealthAdapter(load.db)))
	t.Cleanup(func() { serve(nil) })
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
