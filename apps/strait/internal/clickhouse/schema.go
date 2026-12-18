package clickhouse

import (
	"context"
	"fmt"
	"time"
)

const (
	tableRunAnalytics = "run_analytics"
	tableRunEvents    = "run_events"

	tablePipelineApprovals = "pipeline_approval_events"
	tablePipelineRuns      = "pipeline_run_analytics"
	tablePipelineSteps     = "pipeline_step_analytics"
	tableEventTriggers     = "event_trigger_events"
)

// How many of its last inserts a table remembers the tokens of. A repeat is dropped only while its token is remembered,
// so a window has to outlast every insert that can overtake one that was read in time and sent late: the relay gives up
// on an insert 30 seconds after its read. The fastest insert measured took 2 ms, so 15,000 can overtake one. The windows
// are over three times what is needed, and a full one costs a few MB and no time.
const (
	exportTokens = 50_000
	// A view's table keeps a token for every month the rows of an insert span, so it forgets sooner than the table the
	// view reads. At most 1,151 a second were measured, so 34,530 can overtake one.
	dailyTokens = 200_000
	// A replicated table also forgets by age. An open batch can wait out an outage of this length.
	tokenMaxAge = 30 * 24 * time.Hour
)

// tokenWindows are the tables the relay writes, and the ones views fill from them.
var tokenWindows = []struct {
	table  string
	tokens int
}{
	{tableRunEvents, exportTokens},
	{tableRunAnalytics, exportTokens},
	{tablePipelineApprovals, exportTokens},
	{tablePipelineRuns, exportTokens},
	{tablePipelineSteps, exportTokens},
	{tableEventTriggers, exportTokens},
	{"run_stats_daily", dailyTokens},
	{"cost_daily", dailyTokens},
}

// RunEventsTable is the DDL for the run_events ClickHouse table.
const RunEventsTable = `
CREATE TABLE IF NOT EXISTS run_events (
    event_id String,
    run_id String,
    project_id String,
    environment_id String DEFAULT '',
    job_id String,
    event_type LowCardinality(String),
    level LowCardinality(String),
    message_class LowCardinality(String),
    metadata_redacted String DEFAULT '{}',
    created_at DateTime64(3),
    inserted_at DateTime64(3) DEFAULT now64(3)
) ENGINE = MergeTree()
PARTITION BY toDate(inserted_at)
ORDER BY (project_id, run_id, created_at)
TTL inserted_at + INTERVAL 90 DAY
`

// RunAnalyticsTable is the DDL for the run_analytics ClickHouse table.
const RunAnalyticsTable = `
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
TTL inserted_at + INTERVAL 365 DAY
`

// PipelineApprovalEventsTable is the DDL for the pipeline_approval_events ClickHouse table.
const PipelineApprovalEventsTable = `
CREATE TABLE IF NOT EXISTS pipeline_approval_events (
    approval_id String,
    pipeline_run_id String,
    step_run_id String,
    project_id String,
    environment_id String DEFAULT '',
    status LowCardinality(String),
    requested_at DateTime64(3),
    approved_at Nullable(DateTime64(3)),
    inserted_at DateTime64(3) DEFAULT now64(3)
) ENGINE = MergeTree()
PARTITION BY toDate(inserted_at)
ORDER BY (project_id, requested_at)
TTL inserted_at + INTERVAL 365 DAY
`

// JobMetadataTable is the DDL for the job_metadata ClickHouse table.
const JobMetadataTable = `
CREATE TABLE IF NOT EXISTS job_metadata (
    job_id String,
    project_id String,
    slug String,
    inserted_at DateTime64(3) DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(inserted_at)
ORDER BY (project_id, job_id)
`

// EventTriggerEventsTable is the DDL for the event_trigger_events ClickHouse table.
const EventTriggerEventsTable = `
CREATE TABLE IF NOT EXISTS event_trigger_events (
    trigger_id String,
    event_key String,
    project_id String,
    environment_id String DEFAULT '',
    source_type LowCardinality(String),
    status LowCardinality(String),
    timeout_secs UInt32,
    wait_duration_ms UInt64,
    created_at DateTime64(3),
    received_at Nullable(DateTime64(3)),
    inserted_at DateTime64(3) DEFAULT now64(3)
) ENGINE = MergeTree()
PARTITION BY toDate(inserted_at)
ORDER BY (project_id, event_key, created_at)
TTL inserted_at + INTERVAL 365 DAY
`

// PipelineRunAnalyticsTable is the DDL for the pipeline_run_analytics ClickHouse table.
const PipelineRunAnalyticsTable = `
CREATE TABLE IF NOT EXISTS pipeline_run_analytics (
    pipeline_run_id String,
    pipeline_id String,
    project_id String,
    environment_id String DEFAULT '',
    status LowCardinality(String),
    triggered_by LowCardinality(String),
    step_count UInt16,
    duration_ms UInt64,
    created_at DateTime64(3),
    started_at Nullable(DateTime64(3)),
    finished_at Nullable(DateTime64(3)),
    inserted_at DateTime64(3) DEFAULT now64(3)
) ENGINE = MergeTree()
PARTITION BY toDate(inserted_at)
ORDER BY (project_id, pipeline_id, created_at)
TTL inserted_at + INTERVAL 365 DAY
`

// PipelineStepAnalyticsTable is the DDL for the pipeline_step_analytics ClickHouse table.
const PipelineStepAnalyticsTable = `
CREATE TABLE IF NOT EXISTS pipeline_step_analytics (
    step_run_id String,
    pipeline_run_id String,
    pipeline_id String,
    project_id String,
    environment_id String DEFAULT '',
    step_ref String,
    status LowCardinality(String),
    duration_ms UInt64,
    attempt UInt8,
    error String DEFAULT '',
    created_at DateTime64(3),
    started_at Nullable(DateTime64(3)),
    finished_at Nullable(DateTime64(3)),
    inserted_at DateTime64(3) DEFAULT now64(3)
) ENGINE = MergeTree()
PARTITION BY toDate(inserted_at)
ORDER BY (project_id, pipeline_id, pipeline_run_id, created_at)
TTL inserted_at + INTERVAL 365 DAY
`

// WebhookDeliveryEventsTable is the DDL for the webhook_delivery_events ClickHouse table.
const WebhookDeliveryEventsTable = `
CREATE TABLE IF NOT EXISTS webhook_delivery_events (
    delivery_id String,
    run_id String,
    job_id String,
    project_id String,
    webhook_host String,
    status LowCardinality(String),
    attempts UInt8,
    last_status_code UInt16,
    duration_ms UInt64,
    event_type LowCardinality(String),
    created_at DateTime64(3),
    delivered_at Nullable(DateTime64(3)),
    inserted_at DateTime64(3) DEFAULT now64(3)
) ENGINE = MergeTree()
PARTITION BY toDate(inserted_at)
ORDER BY (project_id, webhook_host, created_at)
TTL inserted_at + INTERVAL 365 DAY
`

// RunStatsDailyTable is the DDL for the pre-aggregated daily run stats table.
const RunStatsDailyTable = `
CREATE TABLE IF NOT EXISTS run_stats_daily (
    project_id String,
    job_id String,
    day Date,
    total UInt64,
    completed UInt64,
    failed UInt64,
    timed_out UInt64,
    total_cost_microusd Int64,
    inserted_at DateTime64(3) DEFAULT now64(3)
) ENGINE = SummingMergeTree((total, completed, failed, timed_out, total_cost_microusd))
PARTITION BY toYYYYMM(day)
ORDER BY (project_id, job_id, day)
TTL day + INTERVAL 365 DAY
`

// RunStatsDailyMV is the materialized view that populates run_stats_daily from run_analytics.
const RunStatsDailyMV = `
CREATE MATERIALIZED VIEW IF NOT EXISTS run_stats_daily_mv
TO run_stats_daily AS` + runStatsDailyQuery

// runStatsDailyQuery sums only. An average cannot be summed, so a reader divides for itself.
const runStatsDailyQuery = `
SELECT
    project_id,
    job_id,
    toDate(created_at, 'UTC') AS day,
    count() AS total,
    countIf(status = 'completed') AS completed,
    countIf(status = 'failed') AS failed,
    countIf(status = 'timed_out') AS timed_out,
    sum(cost_microusd) AS total_cost_microusd
FROM run_analytics
GROUP BY project_id, job_id, day
`

// CostDailyTable is the DDL for the pre-aggregated daily cost table.
const CostDailyTable = `
CREATE TABLE IF NOT EXISTS cost_daily (
    project_id String,
    day Date,
    usage_cost_microusd Int64,
    compute_cost_microusd Int64,
    run_count UInt64,
    inserted_at DateTime64(3) DEFAULT now64(3)
) ENGINE = SummingMergeTree((usage_cost_microusd, compute_cost_microusd, run_count))
PARTITION BY toYYYYMM(day)
ORDER BY (project_id, day)
TTL day + INTERVAL 365 DAY
`

// CostDailyMV is the materialized view that populates cost_daily from run_analytics.
const CostDailyMV = `
CREATE MATERIALIZED VIEW IF NOT EXISTS cost_daily_mv
TO cost_daily AS` + costDailyQuery

const costDailyQuery = `
SELECT
    project_id,
    toDate(created_at, 'UTC') AS day,
    0 AS usage_cost_microusd,
    sum(compute_cost_microusd) AS compute_cost_microusd,
    count() AS run_count
FROM run_analytics
GROUP BY project_id, day
`

// schemaAlterations contains ALTER TABLE statements for adding columns on
// existing tables. Each statement must be idempotent (ADD COLUMN IF NOT EXISTS).
var schemaAlterations = []struct {
	table string
	ddl   string
}{
	{
		tableRunAnalytics,
		"ALTER TABLE run_analytics ADD COLUMN IF NOT EXISTS tags String DEFAULT '{}'",
	},
	{
		tableRunAnalytics,
		"ALTER TABLE run_analytics ADD COLUMN IF NOT EXISTS job_version_id String DEFAULT ''",
	},
	{
		tableRunEvents,
		"ALTER TABLE run_events ADD COLUMN IF NOT EXISTS message_class LowCardinality(String) DEFAULT ''",
	},
	{
		tableRunEvents,
		"ALTER TABLE run_events ADD COLUMN IF NOT EXISTS metadata_redacted String DEFAULT '{}'",
	},
	{
		"webhook_delivery_events",
		"ALTER TABLE webhook_delivery_events ADD COLUMN IF NOT EXISTS webhook_host String DEFAULT ''",
	},
	{
		tableRunEvents,
		"ALTER TABLE run_events ADD COLUMN IF NOT EXISTS environment_id String DEFAULT '' AFTER project_id",
	},
	{
		tableRunAnalytics,
		"ALTER TABLE run_analytics ADD COLUMN IF NOT EXISTS environment_id String DEFAULT '' AFTER project_id",
	},
	{
		tablePipelineApprovals,
		"ALTER TABLE pipeline_approval_events ADD COLUMN IF NOT EXISTS environment_id String DEFAULT '' AFTER project_id",
	},
	{
		tablePipelineRuns,
		"ALTER TABLE pipeline_run_analytics ADD COLUMN IF NOT EXISTS environment_id String DEFAULT '' AFTER project_id",
	},
	{
		tablePipelineSteps,
		"ALTER TABLE pipeline_step_analytics ADD COLUMN IF NOT EXISTS environment_id String DEFAULT '' AFTER project_id",
	},
	{
		tableEventTriggers,
		"ALTER TABLE event_trigger_events ADD COLUMN IF NOT EXISTS environment_id String DEFAULT '' AFTER project_id",
	},
}

// BillingEventsTable is the DDL for the billing_events ClickHouse table.
const BillingEventsTable = `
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
TTL toDateTime(timestamp) + INTERVAL 90 DAY
`

// CreateSchema creates all ClickHouse tables. Idempotent (IF NOT EXISTS).
// It also applies schema alterations for columns added after initial table creation.
func CreateSchema(ctx context.Context, c *Client) error {
	if c == nil {
		return nil
	}

	tables := []struct {
		name string
		ddl  string
	}{
		{tableRunEvents, RunEventsTable},
		{tableRunAnalytics, RunAnalyticsTable},
		{tablePipelineApprovals, PipelineApprovalEventsTable},
		{"job_metadata", JobMetadataTable},
		{"webhook_delivery_events", WebhookDeliveryEventsTable},
		{tablePipelineRuns, PipelineRunAnalyticsTable},
		{tablePipelineSteps, PipelineStepAnalyticsTable},
		{tableEventTriggers, EventTriggerEventsTable},
		{"run_stats_daily", RunStatsDailyTable},
		{"cost_daily", CostDailyTable},
		{"billing_events", BillingEventsTable},
	}

	for _, t := range tables {
		if err := c.Exec(ctx, t.ddl); err != nil {
			return fmt.Errorf("create table %s: %w", t.name, err)
		}
	}

	// Apply column additions to existing tables.
	for _, alt := range schemaAlterations {
		if err := c.Exec(ctx, alt.ddl); err != nil {
			return fmt.Errorf("alter table %s: %w", alt.table, err)
		}
	}

	if err := setTokenWindows(ctx, c); err != nil {
		return err
	}

	return createDailyViews(ctx, c)
}

// createDailyViews makes the views that fill the daily tables, which have to exist by then.
func createDailyViews(ctx context.Context, c *Client) error {
	views := []struct {
		name  string
		ddl   string
		query string
	}{
		{"run_stats_daily_mv", RunStatsDailyMV, runStatsDailyQuery},
		{"cost_daily_mv", CostDailyMV, costDailyQuery},
	}
	for _, v := range views {
		if err := c.Exec(ctx, v.ddl); err != nil {
			return fmt.Errorf("create materialized view %s: %w", v.name, err)
		}
		// A view made by an earlier release keeps its query until it is told otherwise.
		if err := c.Exec(ctx, "ALTER TABLE "+v.name+" MODIFY QUERY "+v.query); err != nil {
			return fmt.Errorf("update materialized view %s: %w", v.name, err)
		}
	}

	// The column held sums of averages. It goes after the view stopped writing it.
	if err := c.Exec(ctx, "ALTER TABLE run_stats_daily DROP COLUMN IF EXISTS avg_duration_ms"); err != nil {
		return fmt.Errorf("drop the average of run_stats_daily: %w", err)
	}

	return nil
}

func setTokenWindows(ctx context.Context, c *Client) error {
	for _, w := range tokenWindows {
		// Both names, because a deployment can run on either engine and each reads its own.
		ddl := fmt.Sprintf("ALTER TABLE %s MODIFY SETTING non_replicated_deduplication_window = %d, "+
			"replicated_deduplication_window = %d, replicated_deduplication_window_seconds = %d",
			w.table, w.tokens, w.tokens, int(tokenMaxAge.Seconds()))
		if err := c.Exec(ctx, ddl); err != nil {
			return fmt.Errorf("set the token window of %s: %w", w.table, err)
		}
	}
	return nil
}
