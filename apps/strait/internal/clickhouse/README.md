# clickhouse

The optional analytics store. A `Client` connects when `CLICKHOUSE_ENABLED` is true; an `Exporter`
buffers run, pipeline, webhook and approval records and inserts them in batches; an `AnalyticsStore`
answers the analytics reads that the API serves from ClickHouse instead of Postgres. Postgres stays
the source of truth: nothing the engine decides ever reads ClickHouse, and a deployment without it
works in full. `internal/events` (the relay's export step) and the webhook worker feed the exporter;
`internal/api` reads through the analytics store.

## Interface

- `New(Config, logger) (*Client, error)`: nil client when disabled (a valid state). `Healthy`, `Close`,
  `DB`, `Exec`, `Query`, `QueryRow`.
- `CreateSchema(ctx, client)`: creates the tables below if they are missing.
- `NewExporter(client, ExporterConfig, logger)`, `Start(ctx)`, `Stop()`, `Enqueue(record) bool`,
  `Insert(ctx, records)`, `Healthy`, `PendingCount`, `PendingSnapshot`, `WithMetrics`. Record types:
  `RunEventRecord`, `RunAnalyticsRecord`, `PipelineApprovalEventRecord`, `JobMetadataRecord`,
  `EventTriggerEventRecord`, `PipelineRunAnalyticsRecord`, `PipelineStepAnalyticsRecord`,
  `WebhookDeliveryEventRecord`.
- `NewAnalyticsStore(client, pgFallback)`: the `Get*` analytics reads (performance, cost, run
  timelines and failures, job and tag rankings, pipeline and webhook stats, event volume), plus
  `...Scoped` forms that take a `store.ProjectScope`. `PgHealthQuerier` and `PgHealthAdapter` supply
  the few numbers that stay in Postgres.

## Hides

The ClickHouse driver, the DDL, batching, the ring buffer, and size accounting.

## Seams

- `PgHealthQuerier`: Postgres answers job counts, queue depth and reported cost.
- The exporter's `Enqueue` is the one entry for writers; `Insert` is the synchronous path the outbox
  relay uses so it can mark an event exported only after the insert.

## Edges

Imports `httputil`, `store` and `telemetry`. Imported by `api`, `events`, `webhook` and `cmd/strait`.

## Data

Owns the ClickHouse tables (`run_events`, `run_analytics`, `job_metadata`, pipeline and step
analytics, webhook and event trigger events, and the summing rollups). Retention is a ClickHouse TTL:
90 days for run events and 365 for the rest. It reads Postgres only through `PgHealthQuerier`.

## How it works

1. `cmd/strait` builds the client and exporter when enabled, calls `CreateSchema`, and starts the
   exporter before the workers.
2. `Enqueue` appends to a bounded ring and returns false when the record is dropped; a flush runs every
   `CLICKHOUSE_FLUSH_INTERVAL` or `CLICKHOUSE_BATCH_SIZE` records.
3. A failed batch is requeued until it is over the byte cap or out of retries, then dropped and
   counted.
4. The relay's export step uses `Insert` for run rows and timelines in pages, and marks its outbox
   events exported after the insert ([specs/timeline-export](../../specs/timeline-export/README.md)).
5. Analytics reads run SQL against ClickHouse with a project filter.

## Invariants and gotchas

- ClickHouse is best effort for analytics, never for correctness. A drop is a metric and a log, not an
  error to the caller. The retention of runs and inbound events waits when the export lags more than six hours.
- ClickHouse has no row level security. Every analytics query must filter by `project_id`; use the
  `...Scoped` form so the scope, not a string, names the project.
- Record fields carry no payload bodies: `message_class` and `metadata_redacted` exist so a log line
  or a secret never lands in analytics.
- The exporter buffer is bounded by bytes. A stalled ClickHouse costs `Enqueue` no more than a healthy
  one.
- A flush that panics is logged and loses its batch; the loop goes on with the next one.
- `BillingEventRecord` and its insert remain in the exporter, but no caller writes them; billing was
  removed from the server.

## Testing

Unit tests cover the ring, the exporter's retry and drop rules, and query shapes. Integration tests
run a real ClickHouse from `testutil.SetupTestClickHouse`. Crash and chaos tests read it through
`crash.ReadAnalytics`. The export order is modelled in `specs/timeline-export`.

## Changing it

A new column changes the DDL, the record, the insert, and every read; existing deployments need an
`ALTER` in `CreateSchema`, since the DDL only creates missing tables. A new analytics read goes
through `AnalyticsStore` with a scoped form, and the user docs
(`apps/docs/concepts/clickhouse-analytics.mdx`) change with it.
