//go:build integration

package clickhouse_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	driver "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// The two tables as the release before the renames made them.
const (
	oldRunAnalytics = `
CREATE TABLE IF NOT EXISTS run_analytics (
    run_id String,
    job_id String,
    project_id String,
    environment_id String DEFAULT '',
    status LowCardinality(String),
    execution_mode LowCardinality(String),
    attempt UInt8,
    duration_ms UInt64,
    queue_wait_ms UInt64,
    cost_microusd Int64,
    compute_cost_microusd Int64,
    triggered_by LowCardinality(String),
    tags String DEFAULT '{}',
    job_version_id String DEFAULT '',
    created_at DateTime64(3),
    started_at Nullable(DateTime64(3)),
    finished_at Nullable(DateTime64(3)),
    inserted_at DateTime64(3) DEFAULT now64(3)
) ENGINE = MergeTree()
PARTITION BY toDate(inserted_at)
ORDER BY (project_id, job_id, created_at)
TTL inserted_at + INTERVAL 365 DAY`
	oldBillingEvents = `
CREATE TABLE IF NOT EXISTS billing_events (
    timestamp  DateTime64(3, 'UTC'),
    org_id     String,
    project_id String DEFAULT '',
    event_type LowCardinality(String),
    feature    LowCardinality(String) DEFAULT '',
    plan_tier  LowCardinality(String),
    details    String DEFAULT '{}'
) ENGINE = MergeTree()
ORDER BY (org_id, event_type, timestamp)
TTL toDateTime(timestamp) + INTERVAL 90 DAY`

	renameTable  = `RENAME TABLE billing_events TO usage_events`
	renameColumn = `ALTER TABLE run_analytics RENAME COLUMN execution_mode TO dispatch_mode`
)

// oldInsert is the export of one run by the release before the renames.
func oldInsert(ctx context.Context, f batchFixture, batch clickhouse.Batch, run string) error {
	ctx = driver.Context(ctx, driver.WithSettings(driver.Settings{
		"insert_deduplication_token": batch.Token, "insert_deduplicate": 1,
		"deduplicate_blocks_in_dependent_materialized_views": 1, "async_insert": 0,
	}))
	return f.client.Exec(ctx, `INSERT INTO run_analytics (run_id, job_id, project_id, status, execution_mode, attempt,
		duration_ms, queue_wait_ms, cost_microusd, compute_cost_microusd, triggered_by, created_at, inserted_at)
		VALUES (?, 'job', 'old', 'completed', 'worker', 1, 5, 5, 0, 0, 'api', ?, ?)`, run, batch.InsertedAt, batch.InsertedAt)
}

// A ClickHouse that an earlier release filled keeps every row under the new names, whatever state an upgrade that
// stopped left it in, and drops a batch that was sent before the rename and is sent again after it.
func TestUpgradeRenames(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel) // the subtests are parallel and outlive this function
	server, err := testutil.SetupTestClickHouse(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate(context.WithoutCancel(ctx))) })

	connect := func(t *testing.T, database string) batchFixture {
		t.Helper()
		client, err := clickhouse.New(clickhouse.Config{URL: server.URL, Database: database, Enabled: true}, nil)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, client.Close()) })
		return batchFixture{client: client, exporter: clickhouse.NewExporter(client, clickhouse.ExporterConfig{Enabled: true}, nil)}
	}
	admin := connect(t, testutil.TestClickHouseDatabase)
	sent := clickhouse.Batch{Token: uuid.NewString(), InsertedAt: time.Now().UTC()}

	// oldDatabase has the schema of the earlier release, one exported run and one row of billing_events.
	oldDatabase := func(t *testing.T) batchFixture {
		t.Helper()
		name := "old_" + uuid.NewString()[:8]
		admin.exec(t, ctx, "CREATE DATABASE "+name)
		f := connect(t, name)
		for _, ddl := range []string{
			oldRunAnalytics, oldBillingEvents,
			clickhouse.RunStatsDailyTable, clickhouse.CostDailyTable, clickhouse.RunStatsDailyMV, clickhouse.CostDailyMV,
		} {
			f.exec(t, ctx, ddl)
		}
		for table, tokens := range map[string]int{"run_analytics": 50_000, "run_stats_daily": 200_000, "cost_daily": 200_000} {
			f.exec(t, ctx, fmt.Sprintf(`ALTER TABLE %s MODIFY SETTING non_replicated_deduplication_window = %d`, table, tokens))
		}
		for view, ddl := range map[string]string{"run_stats_daily_mv": clickhouse.RunStatsDailyMV, "cost_daily_mv": clickhouse.CostDailyMV} {
			_, query, found := strings.Cut(ddl, " AS\n")
			require.True(t, found)
			f.exec(t, ctx, "ALTER TABLE "+view+" MODIFY QUERY "+query)
		}
		require.NoError(t, oldInsert(ctx, f, sent, "before"))
		f.exec(t, ctx, `INSERT INTO billing_events (timestamp, org_id, event_type, plan_tier) VALUES (now64(3), 'org', 'plan_changed', 'pro')`)
		return f
	}
	requireRenamed := func(t *testing.T, f batchFixture) {
		t.Helper()
		assert.Equal(t, 1, f.count(t, ctx, `SELECT count() FROM run_analytics WHERE run_id = 'before' AND dispatch_mode = 'worker'`))
		assert.Equal(t, 1, f.count(t, ctx, `SELECT count() FROM usage_events WHERE org_id = 'org' AND event_type = 'plan_changed'`))
		assert.Zero(t, f.count(t, ctx, `SELECT count() FROM system.columns WHERE database = currentDatabase() AND name = 'execution_mode'`))
	}
	exportRun := func(t *testing.T, f batchFixture, batch clickhouse.Batch) {
		t.Helper()
		require.NoError(t, f.exporter.Insert(ctx, batch, []any{clickhouse.RunAnalyticsRecord{
			RunID: "after", JobID: "job", ProjectID: "old", Status: "completed", DispatchMode: "http", CreatedAt: batch.InsertedAt,
		}}))
	}

	for name, stopped := range map[string][]string{
		"before its first step":     nil,
		"after the table":           {renameTable},
		"after the column":          {renameColumn},
		"after both":                {renameTable, renameColumn},
		"before a second old start": {renameTable, renameColumn, oldBillingEvents, oldRunAnalytics},
	} {
		t.Run("INS-090 EVT-229 an upgrade that stopped "+name+" is completed, and runs again", func(t *testing.T) {
			t.Parallel()
			f := oldDatabase(t)
			for _, statement := range stopped {
				f.exec(t, ctx, statement)
			}
			// The answer to this batch was lost, so the new release sends it again.
			exportRun(t, f, sent)
			requireRenamed(t, f)
			assert.Equal(t, [3]int{1, 1, 1}, f.runs(t, ctx, "old"), "the token from before the rename still drops the batch")

			require.NoError(t, clickhouse.CreateSchema(ctx, f.client))
			exportRun(t, f, sent)
			fresh := batchOf(sent.InsertedAt)
			exportRun(t, f, fresh)
			exportRun(t, f, fresh)
			requireRenamed(t, f)
			assert.Equal(t, [3]int{2, 2, 2}, f.runs(t, ctx, "old"))
		})
	}

	t.Run("EVT-229 processes that start together all succeed", func(t *testing.T) {
		t.Parallel()
		for range 10 {
			f := oldDatabase(t)
			group := tasks.New(t)
			errs := make([]error, 8)
			start := time.Now()
			for i := range errs {
				group.Go(func() { errs[i] = clickhouse.CreateSchema(ctx, f.client) })
			}
			group.Wait()
			assert.Less(t, time.Since(start), 30*time.Second, "none waits for a lock that another never gives back")
			for _, err := range errs {
				require.NoError(t, err)
			}
			requireRenamed(t, f)
			exportRun(t, f, sent)
			assert.Equal(t, [3]int{1, 1, 1}, f.runs(t, ctx, "old"))
		}
	})

	t.Run("EVT-229 INS-090 a start that gives up while the old parts are rewritten leaves a table that works", func(t *testing.T) {
		t.Parallel()
		f := oldDatabase(t)
		f.exec(t, ctx, `SYSTEM STOP MERGES run_analytics`)
		hurried, stop := context.WithTimeout(ctx, 2*time.Second)
		defer stop()
		require.Error(t, clickhouse.CreateSchema(hurried, f.client), "the parts cannot be rewritten yet")
		requireRenamed(t, f)

		f.exec(t, ctx, `SYSTEM START MERGES run_analytics`)
		exportRun(t, f, sent)
		requireRenamed(t, f)
		assert.Equal(t, [3]int{1, 1, 1}, f.runs(t, ctx, "old"))
	})

	t.Run("EVT-060 EVT-229 a process of the old release is told of the column, and the new release sends its batch", func(t *testing.T) {
		t.Parallel()
		f := oldDatabase(t)
		require.NoError(t, clickhouse.CreateSchema(ctx, f.client))
		open := batchOf(sent.InsertedAt)
		err := oldInsert(ctx, f, open, "open")
		var exception *driver.Exception
		require.ErrorAs(t, err, &exception)
		assert.EqualValues(t, 16, exception.Code, "NO_SUCH_COLUMN_IN_TABLE, which the old release does not take for a bad row")
		assert.Equal(t, [3]int{1, 1, 1}, f.runs(t, ctx, "old"), "nothing of the batch is in")

		exportRun(t, f, open)
		assert.Equal(t, [3]int{2, 2, 2}, f.runs(t, ctx, "old"))
	})
}
