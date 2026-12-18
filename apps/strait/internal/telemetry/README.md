# telemetry

Traces, metrics, logs, profiles and error reports: OpenTelemetry tracing with a bounded exporter,
the Prometheus metric set (`Metrics`), structured JSON logging with a log bridge, Pyroscope
profiling, Sentry with scrubbing and fixed tags, and two probes (`DBWatchdog` for long
transactions, `PoolSampler` for the gauges of a connection pool). `cmd/strait` initializes it first; every module
that records a span, a metric or a log uses it, and the dashboards and alert rules in
`apps/strait/monitoring/` read what it exports.

## Interface

- `Init` and `InitWithOptions(ctx, service, endpoint, environment, TraceOptions)`: OTLP tracing with a
  head sampler and a bounded span queue; an empty endpoint is a no-op. Returns a shutdown.
- `InitMetrics(service, environment) (*Metrics, http.Handler, shutdown, error)`: every instrument
  lives on `Metrics`, and the handler serves `/metrics`.
- `InitLogBridge`, `NewJSONLogHandler`, `NewTeeHandler`, `SanitizeLogText`: the `slog` pipeline.
- `InitProfiling(ProfilingConfig)`: Pyroscope; no endpoint means a no-op.
- `InitSentry(SentryConfig)`, `NewSentryHandler`, `AddSentryBreadcrumb`, `SentryTag` constants,
  `SetSentryTag`, `RequiredSentryTags`, `DisableSentry`, `MarkExpectedNotFound`,
  `MarkRetryableResolved`, `ScrubSecrets`, `SanitizeValue`.
- `EdgePropagator()`: reads the trace headers of a request from outside. Only the router uses it.
- `span_table.go`: the one table of span names and attribute keys (`SpanExecutorExecute`, `SpanKeyRunID` and the
  rest). `StartSpan` starts a span, and `FailSpan`, `FailSpanExpected` and `FailSpanDefect` mark one failed. An
  error names itself on a span with `SpanErrorCode` (`SpanCoder`). `StepSpanID` and `RecordSpanWithID` give the span
  of a step an id that every process can work out, which needs the generator of `NewSpanIDGenerator`.
- `SetSpanTenant(ctx, projectID, environmentID)`: the only way tenant ids reach telemetry.
- `RunRecovered(task, fn)`: runs one pass of background work, logs a panic in it with the stack and
  says whether there was one. Every background loop and pool task of the server goes through it.
- `TaskHook()`: reports the failures of tick tasks that nobody reads. `cmd/strait` puts it on the context
  of the process with `tick.WithHook`.
- `NewDBWatchdog`, `NewPoolSampler`, `NewRedisMetricsHook`, `SentryPGXTracer`: probes and hooks
  that `cmd/strait` attaches to the pools.

## Hides

The OpenTelemetry and Sentry SDK wiring, exporter batching, the sampler, fingerprint rules, and how
secrets are scrubbed from errors, breadcrumbs, query strings and log text.

## Seams

- `DBPool`, `PoolStatsProvider`, `AuditDrainerStatsProvider`, `AuditSIEMBreakerStateProvider`: narrow
  interfaces so the owners of a pool or a drainer export gauges without this package importing them.
- The Sentry switch (`DisableSentry`) turns every report into a no-op for tests and offline runs.

## Edges

Imports `domain`, `queue` and `store` (Sentry scope helpers and pool stats). Imported by almost every
package; keep its imports few so it never joins a cycle.

## Data

None. The watchdog reads `pg_stat_activity` and exports gauges.

## How it works

1. `Init*` builds exporters and providers once at start; each returns a shutdown that `cmd/strait`
   calls in order during graceful shutdown so the last spans and metrics flush.
2. `InitMetrics` wraps the meter in a guard that drops NaN, infinite and (for counters) negative values
   and counts the drops in `strait_metric_values_rejected_total`, then installs a view that strips
   tenant and run ids from every stream.
3. Spans carry tenant ids through `SetSpanTenant`; the sampler is a pure function of the trace id, so a
   trace is in or out as a whole, and `BoundedSpanProcessor` still exports error spans of unsampled
   traces. Queue claims and enqueues, worker failures and timeouts, outbox delivery, webhook claims,
   log drain delivery, and dispatch calls record their error and error status on the span. The last step
   before the exporter (`spanscrub.go`) drops every key that is not in the table, renames a key to its one
   exported name, writes ids in their public form, keeps only scheme and host of a URL, and replaces a value
   that does not look like an id or a state. No error text leaves in a span: the log with the trace id has it.
4. `EdgePropagator` accepts one valid `traceparent` and starts a new trace for anything else, with no error. It
   keeps a valid `tracestate` of at most 512 bytes and reads no baggage. The sampled flag of a caller is ignored:
   the trace id is continued and the sampler decides by it. `Init` sets the W3C propagator also without an
   endpoint, so the trace of a caller reaches the customer's code on a server that exports nothing.
5. Sentry events pass `BeforeSend`: drop errors marked expected, fingerprint, drop what is over the limit
   of its group, fill the required tags that the capture site did not set (subsystem, mode, region,
   version, and the status class when the error has one), and scrub secrets. An error log also takes
   the project and environment of its span.
6. The limit (`sentry_limit.go`) belongs to the client of `SentryClientOptions`: 60 events in any minute
   for one group, which is the fingerprint, or else the error type and the line that reported it. It
   decides from memory under a short lock, so it never makes a request wait, and
   `strait_sentry_events_dropped_total` counts the drops. At most 256 groups are kept; the groups past
   them share one limit. Transactions and check-ins are not limited.
7. `PoolSampler` reads each database pool when it is scraped. It is the only source of
   `strait_db_pool_*`; `store.PoolTuner` only logs advice.

## Invariants and gotchas

- Metric names are `strait_` plus snake case, with the suffix rules in `metrics_inventory_test.go`. A
  metric that a Prometheus rule or a Grafana panel reads must exist; the rule and dashboard tests fail
  when one is renamed or deleted.
- A gauge takes no unit: the exporter adds `_ratio` to a gauge of unit `"1"`, and every alert on
  the declared name goes silent. `metrics_exported_names_test.go` scrapes every instrument and fails
  on a name that differs from its declaration or that a rule or panel queries and nothing exports. It
  also fails on a label a rule or panel filters, groups or prints by that no call site puts on the
  metric.
- Never put `project_id`, `environment_id`, `org_id`, `job_id`, `run_id`, `pipeline_run_id`,
  `pipeline_id`, `step_ref` or `url_host` on a metric label. The view strips them, but the call-site
  rule is the first defence: one value per tenant is one series per instrument. Those values belong on
  spans and logs.
- A span name or attribute key that is not in `span_table.go` fails `span_names_test.go`, and the
  exporter would drop the key. Use its constants in new code.
- The span queue is bounded and drops under pressure rather than blocking a request; drops are
  counted and logged once a minute.
- A panic in a task of a `tick.Scope` or a `pool.Pool` ends that task, and in a scope also the others.
  Call `RunRecovered` inside the loop, once per pass, so the loop goes on.
- `TaskHook` counts what reached no caller in `strait_background_task_failures_total`, by `kind`
  (`panic`, `lost_error`, `stuck`). A panic that `RunRecovered` took is in the log and not in this
  metric. The span exporter starts before the hook exists, so its task is only logged.
- Never log or report a secret, token, endpoint with credentials or database URL. OTLP endpoint
  parse errors are rewritten so the URL is not repeated.
- Monitoring is load-bearing: a change that removes a trace, metric or log from the worker, queue,
  pipeline or scheduler path needs the dashboard and alert rules updated in the same change.

## Testing

A test reads spans, metrics and logs with `internal/testutil/telemetrytest`. In a test binary `Init` and
`InitLogBridge` return `ErrExportFromTest` for an address outside the machine.

Unit tests cover the guards, redaction, sampling and shutdown drain. Policy tests read the repository:
metric naming, the Prometheus rules (`monitoring/prometheus-rules.yaml`) and Grafana dashboards
reference only registered metrics, each `runbook_url` of an alert opens a page of `apps/docs` that names
the alert (`alert_runbooks_test.go`), and audit dashboards do not drift. Integration tests
(`-tags integration`) cover the watchdog and Sentry breadcrumbs against a real database.

## Changing it

A new span name or attribute key goes in `span_table.go`, an id with its public prefix.
A new metric goes on `Metrics` with its name and help, plus a panel or rule when on-call needs it. The
metric reference, `apps/docs/operations/metrics.mdx`, is written from the code: run
`go test ./internal/telemetry -run TestExportedMetricNames -update-metric-reference`. A new Sentry tag goes in `sentry_tags.go` with its normalizer.
A new setting goes in `internal/config`, `.env.example` and the environment variable page.
