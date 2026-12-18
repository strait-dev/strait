//go:build integration

package clickhouse_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/testutil"
)

// insertRows inserts records of any tables, each table's as a batch of its own.
func insertRows(t *testing.T, ctx context.Context, exporter *clickhouse.Exporter, records []any) {
	t.Helper()
	for _, rows := range lo.GroupBy(records, clickhouse.TableOf) {
		batch := clickhouse.Batch{Token: uuid.NewString(), InsertedAt: time.Now()}
		require.NoError(t, exporter.Insert(ctx, batch, rows))
	}
}

type batchFixture struct {
	client   *clickhouse.Client
	exporter *clickhouse.Exporter
}

func (f batchFixture) exec(t *testing.T, ctx context.Context, query string) {
	t.Helper()
	require.NoError(t, f.client.Exec(ctx, query), query)
}

func (f batchFixture) count(t *testing.T, ctx context.Context, query string, args ...any) int {
	t.Helper()
	row, err := f.client.QueryRow(ctx, query, args...)
	require.NoError(t, err)
	var n uint64
	require.NoError(t, row.Scan(&n), query)
	return int(n)
}

// runs is the number of runs the project has in run_analytics and in each daily table.
func (f batchFixture) runs(t *testing.T, ctx context.Context, project string) [3]int {
	t.Helper()
	return [3]int{
		f.count(t, ctx, `SELECT count() FROM run_analytics WHERE project_id = ?`, project),
		f.count(t, ctx, `SELECT sum(total) FROM run_stats_daily WHERE project_id = ?`, project),
		f.count(t, ctx, `SELECT sum(run_count) FROM cost_daily WHERE project_id = ?`, project),
	}
}

func batchOf(at time.Time) clickhouse.Batch {
	return clickhouse.Batch{Token: uuid.NewString(), InsertedAt: at}
}

// The export of the relay is exact because a repeated batch lands once, in the
// tables and in the daily sums their views keep. This is what it rests on.
func TestBatchOnClickHouse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	server, err := testutil.SetupTestClickHouse(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate(context.WithoutCancel(ctx))) })
	client, err := clickhouse.New(clickhouse.Config{URL: server.URL, Database: testutil.TestClickHouseDatabase, Enabled: true}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	require.NoError(t, clickhouse.CreateSchema(ctx, client))
	f := batchFixture{client: client, exporter: clickhouse.NewExporter(client, clickhouse.ExporterConfig{Enabled: true}, nil)}

	now := time.Now().UTC()
	lastMonth := now.AddDate(0, 0, -now.Day()-1)
	// spread is a run of this month and one of the last, so the views write two partitions.
	spread := func(project string) []any {
		return []any{
			clickhouse.RunAnalyticsRecord{RunID: uuid.NewString(), JobID: "job", ProjectID: project, Status: "completed", CreatedAt: now},
			clickhouse.RunAnalyticsRecord{RunID: uuid.NewString(), JobID: "job", ProjectID: project, Status: "failed", CreatedAt: lastMonth},
		}
	}

	t.Run("INS-090 EVT-216 a batch sent again changes neither the rows nor the daily sums", func(t *testing.T) {
		batch, rows := batchOf(now), spread("again")
		for range 3 {
			require.NoError(t, f.exporter.Insert(ctx, batch, rows))
		}
		assert.Equal(t, [3]int{2, 2, 2}, f.runs(t, ctx, "again"))

		// A retry after the rows changed is still the same batch.
		require.NoError(t, f.exporter.Insert(ctx, batch, spread("again")))
		assert.Equal(t, [3]int{2, 2, 2}, f.runs(t, ctx, "again"))

		require.NoError(t, f.exporter.Insert(ctx, batchOf(now), spread("again")))
		assert.Equal(t, [3]int{4, 4, 4}, f.runs(t, ctx, "again"), "another batch is counted")
	})

	t.Run("INS-090 a server whose defaults turn the tokens off changes nothing", func(t *testing.T) {
		settings := "insert_deduplicate=0&deduplicate_blocks_in_dependent_materialized_views=0&async_insert=1"
		if f.count(t, ctx, `SELECT count() FROM system.settings WHERE name = 'deduplicate_insert'`) > 0 {
			settings += "&deduplicate_insert=disable"
		}
		other, err := clickhouse.New(clickhouse.Config{URL: server.URL + "?" + settings, Database: testutil.TestClickHouseDatabase, Enabled: true}, nil)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, other.Close()) })
		exporter := clickhouse.NewExporter(other, clickhouse.ExporterConfig{Enabled: true}, nil)
		batch, rows := batchOf(now), spread("defaults")
		require.NoError(t, exporter.Insert(ctx, batch, rows))
		require.NoError(t, exporter.Insert(ctx, batch, rows))
		assert.Equal(t, [3]int{2, 2, 2}, f.runs(t, ctx, "defaults"))
	})

	t.Run("INS-090 a start of the server between two sends keeps the tokens", func(t *testing.T) {
		batch, rows := batchOf(now), spread("schema")
		require.NoError(t, f.exporter.Insert(ctx, batch, rows))
		require.NoError(t, clickhouse.CreateSchema(ctx, client))
		f.exec(t, ctx, `OPTIMIZE TABLE run_analytics FINAL`)
		f.exec(t, ctx, `OPTIMIZE TABLE run_stats_daily FINAL`)
		f.exec(t, ctx, `OPTIMIZE TABLE cost_daily FINAL`)
		require.NoError(t, f.exporter.Insert(ctx, batch, rows))
		assert.Equal(t, [3]int{2, 2, 2}, f.runs(t, ctx, "schema"))
	})

	t.Run("INS-090 a retry after midnight goes to the day of its batch", func(t *testing.T) {
		yesterday := now.Add(-24 * time.Hour)
		batch, rows := batchOf(yesterday), spread("midnight")
		require.NoError(t, f.exporter.Insert(ctx, batch, rows))
		require.NoError(t, f.exporter.Insert(ctx, batch, rows))
		assert.Equal(t, [3]int{2, 2, 2}, f.runs(t, ctx, "midnight"))
		assert.Equal(t, 2, f.count(t, ctx, `SELECT count() FROM run_analytics WHERE project_id = 'midnight' AND toDate(inserted_at) = toDate(toDateTime64(?, 3))`,
			yesterday))
	})

	// The windows in schema.go are sized by this rule.
	t.Run("INS-090 a daily table remembers one token for every month of an insert", func(t *testing.T) {
		t.Cleanup(func() { require.NoError(t, clickhouse.CreateSchema(ctx, client)) })
		f.exec(t, ctx, `ALTER TABLE run_stats_daily MODIFY SETTING non_replicated_deduplication_window = 4`)
		batch, rows := batchOf(now), spread("window")
		require.NoError(t, f.exporter.Insert(ctx, batch, rows))

		require.NoError(t, f.exporter.Insert(ctx, batchOf(now), spread("window-other")))
		require.NoError(t, f.exporter.Insert(ctx, batch, rows))
		assert.Equal(t, [3]int{2, 2, 2}, f.runs(t, ctx, "window"), "two inserts of two months fit in four")

		for range 3 {
			require.NoError(t, f.exporter.Insert(ctx, batchOf(now), spread("window-other")))
		}
		require.NoError(t, f.exporter.Insert(ctx, batch, rows))
		assert.Equal(t, [3]int{2, 4, 2}, f.runs(t, ctx, "window"), "past its window a daily table counts a repeat")
	})

	t.Run("INS-090 every table of the relay and of a view remembers enough tokens", func(t *testing.T) {
		for table, tokens := range map[string]int{
			"run_events": 50_000, "run_analytics": 50_000, "pipeline_approval_events": 50_000, "event_trigger_events": 50_000,
			"pipeline_run_analytics": 50_000, "pipeline_step_analytics": 50_000, "run_stats_daily": 200_000, "cost_daily": 200_000,
		} {
			for _, setting := range []string{"non_replicated_deduplication_window", "replicated_deduplication_window"} {
				assert.Equal(t, 1, f.count(t, ctx, `SELECT count() FROM system.tables
					WHERE database = currentDatabase() AND name = ? AND position(create_table_query, ?) > 0`,
					table, fmt.Sprintf(" %s = %d", setting, tokens)), "%s %s", table, setting)
			}
		}
	})

	t.Run("EVT-060 only rows that are at fault are refused", func(t *testing.T) {
		f.exec(t, ctx, `ALTER TABLE run_events ADD CONSTRAINT no_bad CHECK run_id != 'bad'`)
		t.Cleanup(func() { f.exec(t, ctx, `ALTER TABLE run_events DROP CONSTRAINT no_bad`) })
		event := func(run string) clickhouse.RunEventRecord {
			return clickhouse.RunEventRecord{EventID: uuid.NewString(), RunID: run, ProjectID: "refused", CreatedAt: now}
		}
		require.ErrorIs(t, f.exporter.Insert(ctx, batchOf(now), []any{event("good"), event("bad")}), clickhouse.ErrRefused)
		assert.Zero(t, f.count(t, ctx, `SELECT count() FROM run_events WHERE project_id = 'refused'`), "none of a refused batch is in")

		canceled, stop := context.WithCancel(ctx)
		stop()
		err := f.exporter.Insert(canceled, batchOf(now), []any{event("good")})
		require.Error(t, err)
		require.NotErrorIs(t, err, clickhouse.ErrRefused)
	})

	t.Run("INS-090 a view that fails refuses nothing, and the batch sent again completes it", func(t *testing.T) {
		f.exec(t, ctx, `CREATE TABLE picky (n UInt8) ENGINE = MergeTree ORDER BY n`)
		f.exec(t, ctx, `CREATE MATERIALIZED VIEW picky_mv TO picky AS SELECT toUInt8(status) AS n FROM run_analytics WHERE project_id = 'view'`)
		t.Cleanup(func() { f.exec(t, ctx, `DROP TABLE IF EXISTS picky`) })
		batch, rows := batchOf(now), spread("view")
		err := f.exporter.Insert(ctx, batch, rows)
		require.ErrorContains(t, err, "while pushing to view")
		require.NotErrorIs(t, err, clickhouse.ErrRefused, "the rows can be in already")

		f.exec(t, ctx, `DROP VIEW picky_mv`)
		require.NoError(t, f.exporter.Insert(ctx, batch, rows))
		assert.Equal(t, [3]int{2, 2, 2}, f.runs(t, ctx, "view"))
	})

	t.Run("INS-090 a batch without a name, or of two tables, is not sent", func(t *testing.T) {
		rows := spread("unnamed")
		require.Error(t, f.exporter.Insert(ctx, clickhouse.Batch{InsertedAt: now}, rows))
		require.Error(t, f.exporter.Insert(ctx, clickhouse.Batch{Token: "t"}, rows))
		require.Error(t, f.exporter.Insert(ctx, batchOf(now), append(rows, clickhouse.RunEventRecord{ProjectID: "unnamed"})))
		require.Error(t, f.exporter.Insert(ctx, batchOf(now), []any{"a string"}))
		assert.Equal(t, [3]int{}, f.runs(t, ctx, "unnamed"))
	})

	t.Run("INS-090 EVT-069 a client that made no schema makes it before its first batch", func(t *testing.T) {
		f.exec(t, ctx, `CREATE DATABASE empty`)
		late := make([]batchFixture, 2)
		for i := range late {
			client, err := clickhouse.New(clickhouse.Config{URL: server.URL, Database: "empty", Enabled: true}, nil)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, client.Close()) })
			late[i] = batchFixture{client: client, exporter: clickhouse.NewExporter(client, clickhouse.ExporterConfig{Enabled: true}, nil)}
		}
		batch, rows := batchOf(now), spread("late")
		require.NoError(t, late[0].exporter.Insert(ctx, batch, rows))
		require.NoError(t, late[1].exporter.Insert(ctx, batch, rows))
		assert.Equal(t, [3]int{2, 2, 2}, late[0].runs(t, ctx, "late"), "the views and the token windows were there for the first batch")
	})

	t.Run("EVT-231 a row of every table keeps its project and environment", func(t *testing.T) {
		// A table made by a release before the column gets it at the next start.
		f.exec(t, ctx, `ALTER TABLE run_events DROP COLUMN environment_id`)
		require.NoError(t, clickhouse.CreateSchema(ctx, client))
		rows := func(project, env string) []any {
			return []any{
				clickhouse.RunEventRecord{ProjectID: project, EnvironmentID: env, CreatedAt: now},
				clickhouse.RunAnalyticsRecord{ProjectID: project, EnvironmentID: env, CreatedAt: now},
				clickhouse.PipelineApprovalEventRecord{ApprovalID: "a", ProjectID: project, EnvironmentID: env, Status: "pending", RequestedAt: now},
				clickhouse.EventTriggerEventRecord{TriggerID: "w", ProjectID: project, EnvironmentID: env, Status: "waiting", CreatedAt: now},
				clickhouse.PipelineRunAnalyticsRecord{ProjectID: project, EnvironmentID: env, CreatedAt: now},
				clickhouse.PipelineStepAnalyticsRecord{ProjectID: project, EnvironmentID: env, CreatedAt: now},
			}
		}
		insertRows(t, ctx, f.exporter, rows("tenant-a", "staging"))
		insertRows(t, ctx, f.exporter, rows("tenant-a", "production"))
		insertRows(t, ctx, f.exporter, rows("tenant-b", "staging"))

		for _, row := range rows("", "") {
			table := clickhouse.TableOf(row)
			assert.Equal(t, 2, f.count(t, ctx, `SELECT count() FROM `+table+` WHERE project_id = 'tenant-a'`), table)
			assert.Equal(t, 1, f.count(t, ctx, `SELECT count() FROM `+table+` WHERE project_id = 'tenant-a' AND environment_id = 'staging'`), table)
		}
		stats, err := clickhouse.NewAnalyticsStore(client, nil).GetApprovalStats(ctx, "tenant-b", now.Add(-time.Hour), now.Add(time.Hour))
		require.NoError(t, err)
		assert.Equal(t, 1, stats.TotalRequested, "a read of one project sees no row of another")
	})
}
