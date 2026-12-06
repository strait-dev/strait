# Architecture overview

How the Go server in `apps/strait` is put together today: the modes, the packages, and the path
a run takes from trigger to dispatch. Words come from the [glossary](../glossary.md). A
package with its own `README.md` documents itself there; this file covers what crosses
packages.

## The shape

Strait is one Go binary (module `strait`) inside a Bun and Turbo monorepo. PostgreSQL is the
source of truth for run state, execution ownership, retries, pipelines, and workers. A vendored
and modified SQL snapshot of PgQue is the ready-event log. Redis carries pub/sub, SSE, rate
limits, and the cache bus. Sequin streams Postgres changes (CDC) to Strait's own webhook
receiver.

Strait never runs customer code. It reaches a job in one of two execution modes
(`domain.ExecutionMode`):

- `http`: the executor POSTs a signed request to the job's HTTP endpoint.
- `worker`: a customer worker holds a gRPC stream to the API and receives the run over it.

Strait refuses to boot when Postgres, Redis, or Sequin is missing or unreachable.

## Modes

`cmd/strait` reads `--mode` (or `MODE`) and starts only what that mode needs. It holds wiring,
not product logic: `main.go` connects dependencies, `services.go` holds one `start*` function
per service, each returning early when the mode does not run it.

| Mode | Starts |
|---|---|
| `api` | the HTTP API (chi and Huma, `internal/api`), and the gRPC worker plane (`internal/api/grpc`) when `GRPC_ENABLED` is set |
| `worker` | the executor and its pool (`internal/worker`), the scheduler loops (`internal/scheduler`), the notification and log drain workers |
| `all` | everything above, for local development and small self-host |

Every mode also starts the CDC consumer, the webhook delivery worker, the cache bus,
maintenance, and the database and queue samplers.

## From trigger to run to dispatch

1. **Trigger.** A run starts from the REST API (`internal/api/trigger*.go`), a schedule
   (`internal/scheduler/cron.go`), an event trigger (`internal/api/event_triggers.go` with
   `internal/eventfilter`), a batch flush (`internal/scheduler/batch_flusher.go`), a replay,
   or a pipeline step. The API handler loads the job and checks idempotency, dedup, rate
   limits, and project quotas (`trigger_idempotency.go`, `trigger_dedup.go`,
   `trigger_admission.go`).
2. **Persist and enqueue.** `queue.Queue.Enqueue` (or `EnqueueInTx` inside the caller's
   transaction) writes the `job_runs` row and, when the run is ready, a PgQue ready event in
   the same transaction (`internal/queue/pgque_enqueue.go`). Future enqueues go through the
   enqueue outbox (`internal/queue/outbox.go`).
3. **Wake and claim.** In `worker` mode the executor wakes on Postgres LISTEN/NOTIFY
   (`queue.NewQueueNotifier`) or its poll interval, then claims up to its free capacity
   (`internal/worker/executor_dequeue.go`): HTTP runs first, then runs for worker queues that
   have a connected worker on this replica. Fair-share mode round-robins across partitions.
4. **Dispatch.** The executor moves the run to `executing` and calls customer code:
   `executor_dispatch_http.go` for HTTP endpoints (SSRF guard in
   `executor_dispatch_guards.go`, request signing in `sign.go`, per-endpoint circuit breaker),
   or `executor_worker_mode.go`, which hands the run to the
   gRPC worker plane.
5. **Finish.** The result moves the run to a terminal state through the FSM in
   `internal/domain/fsm.go`: completion, retry with backoff, timeout, or dead letter
   (`executor_completion.go`, `executor_failure.go`, `executor_retry.go`). A run that belongs
   to a pipeline calls back into `internal/workflow`, which starts the next steps. Worker-mode
   results arrive over gRPC and are finalized by the same executor.
6. **Tell everyone.** Run changes reach the dashboard and SSE through Redis pub/sub, webhooks
   and notifications through their workers, and ClickHouse through the exporter when enabled.

The scheduler loops recover what the path above can drop: the reaper retries or fails runs
whose executor went stale and expires old ones (`reaper.go`), the ready-run reconciler re-emits
missing or stale PgQue ready events every 10 seconds, the counter reconciler repairs counters, and retention loops delete
old rows. Singleton loops take a Postgres advisory lock (`internal/scheduler/advisory_lock.go`).

## The monorepo

| Path | Holds |
|---|---|
| `apps/strait/` | The Go server, where most work happens |
| `apps/docs/` | The Mintlify user docs (`.mdx` pages and the `docs.json` nav) |
| `apps/app/` | The web dashboard |
| `packages/` | Shared TypeScript workspaces (`billing`, `config`, `transactional`) and repo config and ops helpers (`configs`, `monitoring`, `scripts`) |
| `.github/workflows/` | CI |
| `lefthook.yml` | Git hooks |

The `@strait/ui` component library is an external npm package, not a workspace. The marketing
site lives in its own repo, <https://github.com/strait-dev/website>, and the user-facing CLI
in <https://github.com/strait-dev/cli>.

## Packages

All under `apps/strait/internal/`. A package with a `README.md` is the source of truth for
itself; check there first.

| Package | Purpose |
|---|---|
| `api/` | HTTP handlers (chi and Huma), auth, RBAC, idempotency, request validation; the gRPC worker plane server under `api/grpc/` |
| `apikeycache/` | API key lookup cache |
| `worker/` | Dequeue loop, executor pool, HTTP dispatch, gRPC worker-mode dispatch, graceful drain |
| `workflow/` | Pipeline engine: step progression, conditions, undo (compensation), durable waits |
| `queue/` | PgQue enqueue and claim, the enqueue outbox, backpressure, LISTEN/NOTIFY |
| `scheduler/` | Cron, reaper, recovery, retention, pool pruner, and other background loops |
| `store/` | Raw `pgx/v5` data access, one file per table area |
| `domain/` | Types, run and pipeline FSMs, execution modes, edition gating |
| `billing/` | Quotas and Stripe (cloud only) |
| `transactional/` | Transactional email client |
| `clickhouse/` | Optional analytics export, schema, exporter |
| `webhook/` | HMAC delivery, retry, circuit breaker, review queue |
| `cdc/` | Sequin-backed change data capture |
| `pubsub/` | Redis (production) and in-memory (tests) pub/sub for SSE |
| `logdrain/` | Datadog, Splunk, and HTTP log forwarding |
| `eventfilter/` | Event-trigger matching rules |
| `notification/` | Slack, email, and PagerDuty channels |
| `health/` | Health checks and scoring |
| `cache/` | Multi-layer caching primitives |
| `dbscan/` | Anomaly detection on run metrics |
| `bundle/` | Export and import of jobs and pipelines as portable bundles |
| `debug/` | Debug bundles for support |
| `migrationlint/` | Safety linter for SQL migrations |
| `crypto/` | Secret encryption, API key hashing, HMAC signing |
| `ratelimit/` | Per-job, per-IP, and per-project limits |
| `usage/` | Usage meters per project and per-project limits from config; see [usage and limits](usage-and-limits.md) |
| `telemetry/` | OpenTelemetry tracing, Prometheus metrics, Pyroscope, Sentry |
| `errors/` | Typed error helpers |
| `httputil/` | HTTP client helpers: SSRF guards, timeouts |
| `config/` | Env var loading through `aconfig` |
| `docscheck/` | The CI check for module READMEs |
| `loadtest/` | Throughput, chaos, and endurance harness |
| `e2e/` | End-to-end test suite |
| `crash/` | Crash harness: runs the real binary, kills it, and checks that no run is lost or repeated (`-tags crash`) |
| `crashpoint/` | Named kill points on the run path; a no-op unless built with `-tags crash` |
| `testutil/` | Test database, factories, assertion helpers |

Outside `internal/`: `cmd/strait/` (entrypoint, wiring, migration runner), `migrations/`
(embedded SQL), `proto/` (worker-plane protobuf, linted by buf), `schemas/strait.json` (the
SDK config schema served at `/schemas/v1/strait.json`), and `monitoring/` (Prometheus rules and
Grafana dashboards).

## Imports between packages

No lint rule restricts imports between packages today, and some packages reach deep into
others (for example `worker` imports `billing`, `store`, and `api/grpc`). Before adding an
import between two packages, list the current edges and keep the graph free of cycles:

```bash
cd apps/strait && go list -f '{{.ImportPath}}: {{join .Imports " "}}' ./internal/... | grep 'strait/internal/<package>'
```

## Editions

The edition is fixed at compile time by a Go build tag. `STRAIT_EDITION` is ignored.

- Community (`go build`): self-hosted, open source, no billing.
- Cloud (`go build -tags cloud`): the hosted orchestrator, with Stripe billing, multiple
  regions, and advanced analytics. Customer code still runs on customer infrastructure.

`domain.ParseEdition()` returns the compiled edition (`internal/domain/edition_community.go`
and `edition_cloud.go`). Cloud-only files start with `//go:build cloud`. The Docker build takes
`--build-arg BUILD_TAGS=cloud`.

## Stack

The libraries a change is expected to reuse rather than replace. Versions live in `go.mod`.

| Need | Library |
|---|---|
| HTTP routing and OpenAPI | `go-chi/chi/v5`, `danielgtaylor/huma/v2` |
| Postgres | `jackc/pgx/v5`, raw SQL, no ORM |
| Cache and pub/sub | `redis/go-redis/v9`, `eko/gocache`, `maypok86/otter` |
| Concurrency and resilience | `sourcegraph/conc`, `alitto/pond/v2`, `failsafe-go` |
| Worker plane | `google.golang.org/grpc`, `protobuf` |
| Analytics (optional) | `ClickHouse/clickhouse-go/v2` |
| Monitoring | OpenTelemetry, Prometheus, Pyroscope, Sentry |
| Helpers | `samber/lo`, `samber/oops`, `samber/slog-multi` |
| CLI internals | `spf13/cobra` |
| JWT | `golang-jwt/jwt/v5` |
| Billing (cloud only) | `stripe/stripe-go/v82` |
| Tests | `testcontainers-go` for real Postgres and Redis |
| Tooling | golangci-lint, lefthook, Biome, govulncheck, gitleaks, buf, zizmor |

## Product docs

The user docs in `apps/docs` explain each feature in depth. Start with
[introduction.mdx](../../../docs/introduction.mdx), [quickstart.mdx](../../../docs/quickstart.mdx),
and [architecture.mdx](../../../docs/architecture.mdx); self-hosting is in
[SELFHOST.md](../../../../SELFHOST.md).

| Area | Pages under `apps/docs` |
|---|---|
| Jobs and runs | `concepts/jobs.mdx`, `concepts/runs.mdx`, `concepts/execution-modes.mdx`, `concepts/versioning.mdx`, `concepts/job-chaining.mdx`, `concepts/batch-operations.mdx` |
| Pipelines (called workflows in the docs) | `concepts/workflows.mdx`, `concepts/compensating-transactions.mdx`, `concepts/durable-workflows.mdx`, `concepts/workflow-simulator.mdx`, `concepts/workflow-test-suites.mdx`, `concepts/workflow-debugger.mdx`, `guides/workflow-approvals.mdx` |
| Resilience and operations | `concepts/retry-strategies.mdx`, `concepts/adaptive-concurrency.mdx`, `concepts/canary-deployments.mdx`, `concepts/cost-budgets.mdx`, `concepts/environments.mdx` |
| Triggers and events | `concepts/scheduling.mdx`, `concepts/event-triggers.mdx`, `concepts/event-sources.mdx`, `concepts/webhooks.mdx`, `concepts/webhook-subscriptions.mdx`, `guides/event-triggers.mdx` |
| Monitoring | `concepts/clickhouse-analytics.mdx`, `concepts/audit-logging.mdx`, `concepts/log-drains.mdx`, `guides/audit-events.mdx` |
| Security | `guides/authentication.mdx`, `guides/rbac.mdx`, `guides/security.mdx`, `guides/idempotency.mdx` |
| Integration and operations | `guides/sdk-integration.mdx`, `guides/deployment.mdx`, `guides/handle-failed-runs.mdx` |
| Reference | `api-reference/`, the runtime OpenAPI document at `/reference/openapi.json`, `configuration/environment-variables.mdx`, and `.env.example` |
