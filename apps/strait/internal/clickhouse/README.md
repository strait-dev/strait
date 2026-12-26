# clickhouse

The optional analytics store. A `Client` connects when `CLICKHOUSE_ENABLED` is true; an `Exporter`
buffers run, pipeline, webhook and approval records and inserts them in batches; an `AnalyticsStore`
answers the analytics reads of the API, which have no Postgres form: ClickHouse answers, or the error says why not. Postgres
stays the source of truth, and a deployment without ClickHouse works in full. The one engine read is the forecast of a job's
cost (`store.GetJobCostEstimate`), which is bounded and goes on without it. `internal/events` (the relay's export step) and the webhook worker feed the exporter;
`internal/rest` reads through the analytics store.

## Interface

- `New(Config, logger) (*Client, error)`: nil client when disabled (a valid state). `Healthy`, `Close`,
  `DB`, `Exec`, `Query`, `QueryRow`.
- `CreateSchema(ctx, client)`: renames what an earlier release named otherwise, creates the tables below if they are
  missing, adds later columns, and sets the token windows. Processes may run it at the same time.
- `Client.EnsureSchema(ctx)`: `CreateSchema`, once in the life of a client made by `New`. `Ping(ctx)` says why the server
  does not answer. `New` does not connect, so a server that is down gives a client all the same.
- `NewExporter(client, ExporterConfig, logger)`, `Start(ctx)`, `Stop()`, `Enqueue(record) bool`,
  `PendingCount`, `PendingSnapshot`, `WithMetrics`. Record types:
  `RunEventRecord`, `RunAnalyticsRecord`, `PipelineApprovalEventRecord`, `JobMetadataRecord`,
  `EventTriggerEventRecord`, `PipelineRunAnalyticsRecord`, `PipelineStepAnalyticsRecord`,
  `WebhookDeliveryEventRecord`.
- `Exporter.Insert(ctx, Batch{Token, InsertedAt}, records)` writes the records of one table (`TableOf`) now. The same
  batch sent again lands once, in the table and in the daily tables. `ErrRefused` means the rows are at fault and none
  is in; any other error says nothing about where they are.
- `NewAnalyticsStore(client, live)`: the `Get*` analytics reads (performance, cost, run
  timelines and failures, job and tag rankings, pipeline and webhook stats, event volume), plus
  `...Scoped` forms that take a `store.ProjectScope`. `LiveCounter` (`PgHealthAdapter`) counts
  the jobs and the queue as they are now, which only Postgres knows.
- `ErrUnavailable` and `ErrQueryTimeout`: why a read has no answer. `internal/rest` turns them into `503
  analytics_unavailable` and `504 analytics_timeout`; a server with no client answers `503 analytics_not_configured`.

## Hides

The ClickHouse driver, the DDL, batching, the ring buffer, and size accounting.

## Seams

- `LiveCounter`: Postgres answers job counts and queue depth.
- The exporter's `Enqueue` is the one entry for writers; `Insert` is the synchronous path the outbox
  relay uses, under the id of its batch, so it can mark an event exported only after the insert.

## Edges

Imports `httputil`, `store` and `telemetry`. Imported by `rest`, `events`, `webhook` and `cmd/strait`.

## Data

Owns the ClickHouse tables (`run_events`, `run_analytics`, `job_metadata`, pipeline and step
analytics, webhook and event trigger events, and the summing rollups). Retention is a ClickHouse TTL:
90 days for run events and 365 for the rest. It reads Postgres only through `LiveCounter`.

## How it works

1. `cmd/strait` builds the client and exporter when enabled, calls `EnsureSchema`, and starts the
   exporter before the workers. When the server is down, the start goes on, and `Insert` and the flush call
   `EnsureSchema` again before they write: without the token windows a repeated batch would be counted twice.
2. `Enqueue` appends to a bounded ring and returns false when the record is dropped; a flush runs every
   `CLICKHOUSE_FLUSH_INTERVAL` or `CLICKHOUSE_BATCH_SIZE` records.
3. A failed batch is requeued until it is over the byte cap or out of retries, then dropped and
   counted.
4. The relay's export step uses `Insert` for its rows and for timelines in pages, and marks its outbox
   events exported after the insert ([specs/timeline-export](../../specs/timeline-export/README.md)).
5. An analytics read (`analytics_read.go`) calls `EnsureSchema`, so a process that started while the server was down needs
   no restart, and gets 10 seconds for all its queries. The server is told the same limit, since a closed HTTP connection
   does not stop a query.
6. A read by day takes whole UTC days from `run_stats_daily` and `cost_daily`, and the parts of days at the edges from
   `run_analytics`.

## Invariants and gotchas

- ClickHouse is best effort for analytics, never for correctness. A drop is a metric and a log, not an
  error to the caller. The retention of runs and inbound events waits when the export lags more than six hours.
- ClickHouse has no row level security. Every analytics query must filter by `project_id`; use the
  `...Scoped` form so the scope, not a string, names the project.
- **A repeated batch is dropped by its token.** A table remembers the tokens of its last inserts, for one partition each.
  So `inserted_at`, which the partitions are cut by, is the time of the batch and not of the insert, and
  `tokenWindows` (`schema.go`) sets how many a table keeps: 50,000, and 200,000 for `run_stats_daily` and `cost_daily`,
  which keep one token for every month an insert touches. The default is none at all. A full window costs a few MB.
- **`Insert` sets every setting it depends on**, because a server profile can turn it off. `deduplicate_insert` overrides
  `insert_deduplicate` on servers that have it, and older servers refuse it, so the client asks once.
- **An error from a view is not a refusal.** The rows are in the table by then, and the same batch sent again completes
  the daily tables.
- Rows of the relay carry `environment_id`, empty for the whole project and for rows written before the column.
  `webhook_delivery_events`, `job_metadata` and the daily tables have none, and no read filters by it: the API refuses a key
  of one environment. A read of one environment has to use the raw rows.
- What goes through `Enqueue` (webhook deliveries) has no token and can be lost with the process or land twice.
- **A time argument goes through `withMilliseconds`.** The driver writes a `time.Time` to the second, so a window would miss
  the rows of its last second. `Client.Exec`, `Query` and `QueryRow` do it; a query over `Client.DB()` does not. The bound
  value is the text of a Unix time, which a column with milliseconds reads and a `Date` does not: cast it first.
- **The daily tables hold counts and sums only.** They once summed averages, which gives no average; a read of durations
  uses the raw rows. Each start replaces the query of the views, which repairs the tables of an older release.
- **A dead letter is a failed run** in every report (`runFailed`). The daily table counts it in `total` and not in `failed`,
  so `GetRunTimeline` adds the dead letters of whole days from `run_analytics`.
- The driver does not watch the context while it dials, so the URL carries a dial timeout of 5 seconds.
- Record fields carry no payload bodies: `message_class` and `metadata_redacted` exist so a log line
  or a secret never lands in analytics.
- The exporter buffer is bounded by bytes. A stalled ClickHouse costs `Enqueue` no more than a healthy
  one.
- A flush that panics is logged and loses its batch; the loop goes on with the next one.
- `UsageEventRecord` and its insert remain in the exporter, but no caller writes them; billing was
  removed from the server.
- **A process of an earlier release cannot export after the rename of `run_analytics.execution_mode` to `dispatch_mode`.**
  ClickHouse answers its insert with an unknown column, which is no `ErrRefused`: the batch stays open, and a current
  process sends it. A column or table that gets a new name is renamed in `CreateSchema`, never copied, so it
  keeps its rows and its insert tokens.
- **Every statement of `CreateSchema` goes through `changeSchema`.** Two processes that change one table can each hold
  what the other waits for, two minutes by default. `changeSchema` waits a second and tries again, so a statement has
  to be one that can run twice. An `ALTER TABLE` first looks if its change is there (`changeSchemaUnless`).
- A view that never had `MODIFY QUERY` forgets its tokens at the first one. `CreateSchema` runs it right after it makes
  the view, before any insert.

## Testing

Unit tests cover the ring, the exporter's retry and drop rules, and query shapes. Integration tests
run a real ClickHouse from `testutil.SetupTestClickHouse`; `batch_integration_test.go` proves what the export rests on. Crash and chaos tests read it through
`crash.ReadAnalytics`. The export order is modelled in `specs/timeline-export`.

## Changing it

A new column changes the DDL, the record, the insert, and every read; existing deployments need an
`ALTER` in `CreateSchema`, since the DDL only creates missing tables. A new analytics read goes
through `AnalyticsStore` with a scoped form, and the user docs
(`apps/docs/concepts/clickhouse-analytics.mdx`) change with it.
