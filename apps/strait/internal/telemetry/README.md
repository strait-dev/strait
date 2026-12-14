# telemetry

Traces, metrics, logs, profiles and error reports: OpenTelemetry tracing with a bounded exporter,
the Prometheus metric set (`Metrics`), structured JSON logging with a log bridge, Pyroscope
profiling, Sentry with scrubbing and fixed tags, and two probes (`DBWatchdog` for long
transactions, `PoolSampler` for pool saturation). `cmd/strait` initializes it first; every module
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
   log drain delivery, and dispatch calls record their error and error status on the span.
4. Sentry events pass `BeforeSend`: scrub secrets, apply the required tags (mode, region, version,
   subsystem), fingerprint, and drop errors marked expected.

## Invariants and gotchas

- Metric names are `strait_` plus snake case, with the suffix rules in `metrics_inventory_test.go`. A
  metric that a Prometheus rule or a Grafana panel reads must exist; the rule and dashboard tests fail
  when one is renamed or deleted.
- A gauge takes no unit: the exporter adds `_ratio` to a gauge of unit `"1"`, and every alert on
  the declared name goes silent. `metrics_exported_names_test.go` scrapes every instrument and fails
  on a name that differs from its declaration or that a rule or panel queries and nothing exports. It
  also fails on a label a rule or panel filters, groups or prints by that no call site puts on the
  metric.
- Never put `project_id`, `environment_id`, `org_id`, `job_id`, `run_id`, `workflow_run_id`,
  `workflow_id`, `step_ref` or `url_host` on a metric label. The view strips them, but the call-site
  rule is the first defence: one value per tenant is one series per instrument. Those values belong on
  spans and logs.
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
  workflow or scheduler path needs the dashboard and alert rules updated in the same change.

## Testing

Unit tests cover the guards, redaction, sampling and shutdown drain. Policy tests read the repository:
metric naming, the Prometheus rules (`monitoring/prometheus-rules.yaml`) and Grafana dashboards
reference only registered metrics, each `runbook_url` of an alert opens a page of `apps/docs` that names
the alert (`alert_runbooks_test.go`), and audit dashboards do not drift. Integration tests
(`-tags integration`) cover the watchdog and Sentry breadcrumbs against a real database.

## Changing it

A new metric goes on `Metrics` with its name and help, plus a panel or rule when on-call needs it, and
the metric reference in `apps/docs`. A new Sentry tag goes in `sentry_tags.go` with its normalizer.
A new setting goes in `internal/config`, `.env.example` and the environment variable page.
