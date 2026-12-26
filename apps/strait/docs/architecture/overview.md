# Architecture overview

How the Go server in `apps/strait` is put together: the modes, the packages, and the path
a run takes from trigger to dispatch. Words come from the [glossary](../../../../GLOSSARY.md). A
package with its own `README.md` documents itself there; this file covers what crosses
packages.

## The shape

Strait is one Go binary (module `strait`) inside a Bun and Turbo monorepo. PostgreSQL is the
source of truth for run state, execution ownership, retries, pipelines, and workers. A vendored
and modified SQL snapshot of PgQue is the ready-event log. Redis carries pub/sub, SSE, rate
limits, and the cache bus. Changes other parts react to are written to a transactional outbox in
Postgres, and a relay delivers them after the commit
([events and sinks](events-and-sinks.md)).

Strait never runs customer code. It reaches a job in one of two execution modes
(`domain.ExecutionMode`):

- `http`: the executor POSTs a signed request to the job's HTTP endpoint.
- `worker`: a customer worker holds a gRPC stream to a gateway and receives the run over it.

Strait refuses to boot when Postgres or Redis is missing or unreachable.

## Modes

`cmd/strait` reads `--mode` (or `MODE`) and starts only what that mode needs. It holds wiring,
not product logic: `main.go` connects dependencies, `pools.go` opens
[one connection pool per path](data-and-tenancy.md#connection-pools), `services.go` holds one
`start*` function per service, and the table in `modes.go` says which modes run each.

| Mode | Starts |
|---|---|
| `api` | the HTTP API (chi and Huma, `internal/rest`) |
| `engine` | the executor and its pool (`internal/worker`), the scheduler loops (`internal/scheduler`), the event relay (`internal/events`), the webhook, notification and log drain workers, the queue ticker (on one engine at a time), the usage sweeps, the pass over late worker results, the database watchdog and the queue health sampler |
| `gateway` | the gRPC worker plane (`internal/workers`), with the loop that delivers the tasks engines address to its workers |
| `all` | everything above, for local development and small self-host |

Every mode also starts the cache bus, its share of the usage and backpressure leases, the job
dependents listener, and the connection pool samplers. An `engine` and a `gateway` serve no HTTP
API, so each opens an ops listener on `OPS_PORT` with `/livez`, `/readyz` and `/metrics`
(`ops_server.go`).

An `api` or a `gateway` runs no loop that has one owner, and neither claims a run. A worker's stream ends
in the gateway's memory, so an `engine` sends it a task through a database row: `engine_workers.go` holds the
sender and `gateway_workers.go` the delivery
([the contract](../../internal/workers/README.md#sending-a-task-to-another-process)). An `all` process hands
its own workers their tasks in memory, and sends to the workers of gateways as an engine does.

## From trigger to run to dispatch

1. **Trigger.** A run starts from the REST API (`internal/rest/trigger*.go`), a schedule
   (`internal/scheduler/cron.go`), an event sent to a source
   (`internal/triggers`, with the filters of `internal/eventfilter`), a debounce or batch flush
   (`internal/scheduler`), a replay, or a pipeline step. The API handler loads the job and checks
   idempotency, dedup, rate limits, and project quotas (`trigger_idempotency.go`,
   `trigger_dedup.go`, `trigger_admission.go`). The API, schedules, events, debounce and batch
   create the run through [`internal/runs`](../../internal/runs/README.md), which owns the
   job-state, idempotency key and dead-letter rules.
2. **Persist and enqueue.** `queue.Queue.Enqueue` (or `EnqueueInTx` inside the caller's
   transaction) writes the `runs` row and, when the run is ready, a PgQue ready event in
   the same transaction (`internal/queue/pgque_enqueue.go`).
3. **Wake and claim.** After the commit the writing node notifies `strait_queue_wake`
   ([`internal/wake`](../../internal/wake/README.md)). The executor of an `engine` wakes on it
   (`queue.NewQueueNotifier`) or on its poll interval, then claims up to its free capacity
   (`internal/worker/executor_dequeue.go`): HTTP runs first, then runs for worker queues that
   have a connected worker with a free slot, on this process or on a gateway. Fair-share mode
   round-robins across partitions.
4. **Dispatch.** The claimed run is `running`; the executor checks the endpoint guards
   (`executor_dispatch_guards.go`), and calls customer code through
   [`internal/dispatch`](../../internal/dispatch/README.md): a signed POST to an HTTP endpoint,
   or an assignment over the gRPC worker plane.
5. **Finish.** The result moves the run on, following the move table described in
   [run lifecycle](run-lifecycle.md): completion, retry with backoff, or dead letter
   (`executor_completion.go`, `executor_failure.go`, `executor_retry.go`). A run that belongs
   to a pipeline calls back into `internal/pipelines`, which starts the next steps. Worker-mode
   results arrive over gRPC and are finalized by the same executor.
6. **Tell everyone.** The move commits with its event, and the relay takes it to the dashboard and
   SSE through Redis, to webhooks, notifications and log drains through their workers, to the Record,
   and to ClickHouse when the export is on ([events and sinks](events-and-sinks.md)).

The scheduler loops recover what the path above can drop: the reaper retries or fails runs
whose executor went stale and expires old ones (`reaper.go`), the ready-run reconciler re-emits
missing or stale PgQue ready events every 10 seconds and releases parked runs left behind, the dependency-release sweep queues held runs whose job dependencies are met (`dependency_release.go`), and retention loops delete old rows. Singleton loops take a Postgres advisory lock (`internal/scheduler/advisory_lock.go`); `internal/scheduler/singletons.go` lists every one with its lock, its modes, and how soon another process leads after a kill.
Schedules are fired by one worker, the holder of the schedule lock
(`internal/scheduler/cron_leader.go`). Each schedule has a row in `schedules` with the next time
to look at it; a job, pipeline or workflow can have up to 100. Triggers on those tables delete the schedules with
their target, start them from now when the target is turned off or on, and keep one default schedule for the cron on
a job or pipeline. The leader takes due rows in
batches and, in one transaction per batch, moves them on, claims each fire's key and writes the
job runs (`internal/scheduler/cron_batch.go`). `CRON_FIRE_WORKERS` workers (3 by default, at most the timer
pool less two, so 3 at the default `DB_MAX_CONNS` of 50; `cronFireWorkers` lowers it at start and logs
it) fire batches at once; each takes only the schedules of the projects in its shard
(`store.TakeDueScheduleShard`), so two workers never wait for the same project's admission lock
([specs/cron-shards](../../specs/cron-shards/README.md)). The limit is the database: a fire costs
about 1.3 ms of server time, nearly all in the run insert, and about 0.1 ms of leader CPU. On a
4 vCPU sandbox one worker fires 1,000 to 1,600 schedules a second and four fire 1,700 to 3,000, so
10,000 schedules due in one minute are all fired within 5 s (p99) and 100,000 within 33 s; with 100,000
schedules spread over the hour, each minute's 1,700 fire within 2 s. It sleeps until the earliest
row is due, at most one second. A pipeline or workflow run is written in a transaction of its own, so the row of
such a schedule moves only after its fire is decided; that transaction checks that the schedule is still the one the
leader read ([specs/schedule-edits](../../specs/schedule-edits/README.md)). The next leader finds whatever was not committed still
due.
Time-based waits (sleep, event wait timeout, approval timeout, run timeout, and pipeline
timeout) are rows of the `timers` table, written by the statement that creates the wait. One
worker leads (`internal/pipelines/timers.go`): it fires due timers in batches, deleting each row
in the transaction that applies its effect, then sleeps until the next due time. Adding a timer
that is due sooner wakes it through `LISTEN`. A step transition that fails becomes a timer too,
and a timer that fails on every retry becomes a dead letter that the API lists and replays.

## The monorepo

| Path | Holds |
|---|---|
| `apps/strait/` | The Go server, where most work happens |
| `apps/docs/` | The Mintlify user docs (`.mdx` pages and the `docs.json` nav) |
| `apps/app/` | The web dashboard |
| `packages/` | Shared TypeScript workspaces (`config`) and repo config and ops helpers (`configs`, `monitoring`, `scripts`) |
| `.github/workflows/` | CI |
| `lefthook.yml` | Git hooks |

The `@setluca/ui` component library is an external npm package, not a workspace. The marketing
site lives in its own repo, <https://github.com/strait-dev/website>, and the user-facing CLI
in <https://github.com/strait-dev/cli>.

## Packages

All under `apps/strait/internal/`. A package with a `README.md` is the source of truth for
itself; check there first.

| Package | Purpose |
|---|---|
| `rest/` | HTTP handlers (chi and Huma), auth, RBAC, idempotency, request validation |
| `access/` | Who a caller is and what they may do: credentials, grants, and permission checks the API wires to the store |
| `apikeycache/` | API key lookup cache |
| `projects/` | Projects, environments, settings, secrets, connections and members, and the sealing of every secret value |
| `runs/` | How a run is created, and runs by tenant scope |
| `worker/` | Dequeue loop, executor pool, endpoint guards, retries, graceful drain |
| `workers/` | The gRPC worker plane: the streams of connected customer workers, the runs sent to them and their results |
| `dispatch/` | The call into customer code: HTTP and worker targets, signing, idempotency key, response limits, typed errors |
| `pipelines/` | Pipeline engine: step progression, conditions, undo, durable waits |
| `workflows/` | Code-first workflows: registration, trigger, the call of customer code, step saves, waits, branches, versions, pause, resume, cancel and cleanups |
| `workflowclient/` | The Go client of code-first workflows (protocol 1.0), which the tests and the shared vectors drive; not part of the server |
| `approvals/` | Who may say yes or no to a pipeline step, their answer, the expiry and the escalation |
| `queue/` | PgQue enqueue and claim, backpressure, the executors' listener |
| `scheduler/` | Cron, reaper, recovery, retention, pool pruner, and other background loops |
| `store/` | Raw `pgx/v5` data access, one file per table area |
| `domain/` | Types, run and pipeline FSMs, execution modes |
| `bigvalue/` | Payloads and results too large for a row: upload, reference, read, release with the owner, and the sweep |
| `deadletter/` | When work is dead-lettered and how many dead letters are kept |
| `clickhouse/` | Optional analytics: the schema, the exporter, and the reads behind `/v2/analytics`, which have no Postgres form |
| `webhook/` | Signed outbound webhook delivery, retry, circuit breaker, and the checks of inbound signatures |
| `events/` | Transactional event outbox and its relay |
| `fanout/` | One delivery row per receiver, for the events the scheduler and the pipeline engine announce themselves |
| `wake/` | The notification a node sends after its commits, to wake the relay, the executors and the timer leader |
| `publicid/` | Gives ids their prefix in what Strait sends, such as a webhook, a live update or a call |
| `pgtuning/` | The PostgreSQL server settings Strait recommends, and the startup check that logs where a server differs |
| `record/` | The Record: one hash chain of audit events per project, its verification, export and retention |
| `pubsub/` | Redis (production) and in-memory (tests) pub/sub for SSE |
| `logdrain/` | Forwarding of the events of finished runs, and of the Record, to a customer's HTTP endpoint |
| `eventfilter/` | Event-trigger matching rules |
| `notification/` | Delivery to a project's Slack, Discord, email, PagerDuty, and signed webhook channels, from rows written with the event |
| `health/` | Health checks and scoring |
| `cache/` | Multi-layer caching primitives |
| `dbscan/` | Row scanning helpers shared by the store and the queue claim statement |
| `insights/` | Anomaly detection: cost spikes with per-organization thresholds, and jobs whose duration or failure rate rises |
| `bundle/` | The portable YAML form of a project's configuration and its diff; `rest` checks and applies it |
| `debug/` | The redaction of debug bundles, and the statsviz and pprof routes of a running server, behind the internal secret |
| `migrationlint/` | Safety linter for SQL migrations |
| `depguardcheck/` | The import rules between packages and their allow-list |
| `skiplocklint/` | The lint that keeps queues off row locks that skip locked rows |
| `gostmtlint/` | The lint that keeps `go` statements out of server code, so every goroutine has an owner |
| `runstatelint/` | The lint that keeps every query that finds runs by state on an index, through `index_state` |
| `crypto/` | Secret encryption, API key hashing, HMAC signing |
| `ratelimit/` | Per-job, per-IP, and per-project limits |
| `redisadapter/` | Deadlines, a circuit breaker, and a named failure policy for every Redis command |
| `usage/` | Usage meters per project, per-project limits from config, run cost records, and project cost budgets; see [usage and limits](usage-and-limits.md) |
| `telemetry/` | OpenTelemetry tracing, Prometheus metrics, Pyroscope, Sentry |
| `errors/` | Stack-capturing error wrapping for critical paths; no package outside its own tests imports it |
| `groupcommit/` | Calls that arrive together share one statement; the worker plane and the call records of the executor use it |
| `httputil/` | HTTP client helpers: SSRF guards, timeouts |
| `config/` | Env var loading through `aconfig` |
| `docscheck/` | The repository checks: module READMEs and their names and links, dashes, dependency policy |
| `coveragecheck/` | The check that the coverage matrices (private, maintainers only) agree with each other and the Go tests; run by `cmd/coveragecheck` |
| `loadtest/` | Throughput, chaos, and endurance harness |
| `e2e/` | End-to-end test suite |
| `crash/` | Crash harness: runs the real binary, kills it, and checks that no run is lost or repeated (`-tags crash`) |
| `crashpoint/` | Named kill points on the run path; a no-op unless built with `-tags crash` |
| `testutil/` | Test database, factories, assertion helpers |

Outside `internal/`: `cmd/strait/` (entrypoint, wiring, migration runner), `migrations/`
(embedded SQL), `proto/` (the worker protocol, linted by buf), `protocol/` (the written worker and workflow
protocols with their examples, the shapes they share with REST, and the words and names that every SDK shares), `cmd/protocompat` (the generated parts of its reference pages), `schemas/strait.json` (the
SDK config schema served at `/schemas/v1/strait.json`), and `monitoring/` (Prometheus rules and
Grafana dashboards).

## Imports between packages

A module is one package under `internal/`, and modules reach each other only along the edges
below. `depguard` in golangci-lint enforces them; the rules in `.golangci.yml` are generated
by [`internal/depguardcheck`](../../internal/depguardcheck/README.md).

### Allowed edges

| Module | May import |
|---|---|
| `runs` | `dispatch`, `usage`, `events`, `record`, `projects` |
| `dispatch` | `workers`, `projects` |
| `triggers` | `runs` |
| `pipelines` | `runs`, `dispatch`, `approvals` |
| `workflows` | `runs`, `dispatch` |
| `actions` | `runs`, `rules`, `approvals`, `dispatch`, `record`, `usage` |
| `rules` | nothing (pure; its loader in `rules/loader` reads tables and principals) |
| `approvals` | `events`, `record`, `access` |
| `record` | `projects` |
| `agents` | `runs`, `actions` |
| `entities` | `runs`, `dispatch`, `events` |
| `principals`, `access`, `projects`, `usage`, `insights`, `bigvalue`, `bundles`, `debug` | shared packages only |
| `events` | shared packages and its sinks |
| `workers` | `access` |
| `rest`, `mcp` | any module |

Around the table:

- Every module may use the shared packages: `domain`, `store`, the generated worker protocol
  types, `crypto`, `config`, `deadletter`, `telemetry`, `testutil`, `errors`, `redisadapter`,
  `crashpoint`, `groupcommit`, `pgtuning`, `publicid`, `wake`, and `dispatch/workertask` (the worker task result
  `dispatch` and the worker plane exchange). `rules`
  keeps only `domain` and `errors`, and may not read the clock, the network, or the process.
- `domain`, `crypto`, and `errors` import no module.
- Only `internal/store` imports the database driver (`pgx`), and `internal/wake`, which hooks
  the pool's connections.
- `httputil`, the SSRF-guarded client, is imported only by `dispatch` and the sinks.
  `cache` and `ratelimit` are imported by `runs`, `rest`, and `access`.
- `cmd/strait` may import anything, but only its wiring files use the store and the driver.
- The end-to-end, load, and crash suites, test files, and generated protocol code are exempt.
- `workflowclient`, the client of code-first workflows, imports `crypto` and nothing else of the server, and no
  server package imports it.

Much of the server does not fit the table: `worker`, `queue`, `scheduler`, and
the other packages that are not modules may use the shared packages, and each of their other
internal imports is a line in [`allowlist.txt`](../../internal/depguardcheck/allowlist.txt)
with the module whose work removes it. That list only shrinks. `worker` may also
import `dispatch`, a module of the home it moves to, and `scheduler` may import `fanout`.

### Queues

No package builds a queue on `SELECT ... FOR UPDATE SKIP LOCKED`. The remaining uses are
listed in [`internal/skiplocklint`](../../internal/skiplocklint/README.md), and that list only
shrinks.

## One build

Strait has one edition and one build: `go build` is the only build, with no build tags (the
crash harness and the test layers use tags, the product does not). There are no plans, tiers,
or entitlements in the server, and it has no Stripe code. Pricing lives outside the repo and
reads the usage meters through the API. `STRAIT_EDITION` and the billing variables are ignored;
`internal/config` logs one warning per removed variable that is still set.

## Stack

The libraries a change is expected to reuse rather than replace. Versions live in `go.mod`.

| Need | Library |
|---|---|
| HTTP routing and OpenAPI | `go-chi/chi/v5`, `danielgtaylor/huma/v2` |
| Postgres | `jackc/pgx/v5`, raw SQL, no ORM |
| Cache and pub/sub | `redis/go-redis/v9`, `eko/gocache`, `maypok86/otter` |
| Concurrency and resilience | `leonardomso/tick` (`tick`, `tick/pool`, `tick/guard`) |
| Worker plane | `google.golang.org/grpc`, `protobuf` |
| Analytics (optional) | `ClickHouse/clickhouse-go/v2` |
| Monitoring | OpenTelemetry, Prometheus, Pyroscope, Sentry |
| Helpers | `samber/lo`, `samber/oops`, `samber/slog-multi` |
| CLI internals | `spf13/cobra` |
| JWT | `golang-jwt/jwt/v5` |
| Tests | `testcontainers-go` for real Postgres and Redis |
| Tooling | golangci-lint, lefthook, Biome, govulncheck, gitleaks, buf, zizmor |

## Product docs

The user docs in `apps/docs` explain each feature in depth. Start with
[introduction.mdx](../../../docs/introduction.mdx), [quickstart.mdx](../../../docs/quickstart.mdx),
and [architecture.mdx](../../../docs/architecture.mdx); self-hosting is in
[SELFHOST.md](../../../../SELFHOST.md).

| Area | Pages under `apps/docs` |
|---|---|
| Jobs and runs | `concepts/jobs.mdx`, `concepts/runs.mdx`, `concepts/execution-modes.mdx`, `concepts/versioning.mdx`, `concepts/job-chaining.mdx`, `concepts/batch-operations.mdx`, `concepts/projects.mdx` |
| Pipelines | `concepts/pipelines.mdx`, `concepts/compensating-transactions.mdx`, `concepts/durable-pipelines.mdx`, `concepts/pipeline-simulator.mdx`, `concepts/pipeline-test-suites.mdx`, `concepts/pipeline-debugger.mdx` |
| Workflows | `concepts/durable-workflows.mdx`, `concepts/workflow-waits.mdx`, `concepts/workflow-versions.mdx`, `concepts/workflow-lifecycle.mdx`, `concepts/large-values.mdx`, `reference/workflow-protocol.mdx`, `reference/workflow-limits.mdx` |
| Approvals | `concepts/approvals.mdx`, `guides/pipeline-approvals.mdx` |
| Resilience and operations | `concepts/retry-strategies.mdx`, `concepts/adaptive-concurrency.mdx`, `concepts/canary-deployments.mdx`, `concepts/cost-budgets.mdx`, `concepts/environments.mdx`, `concepts/bundles.mdx` |
| Triggers and events | `concepts/scheduling.mdx`, `concepts/event-triggers.mdx`, `concepts/event-sources.mdx`, `concepts/webhooks.mdx`, `concepts/webhook-subscriptions.mdx`, `concepts/waits.mdx`, `guides/webhooks-and-events.mdx`, `guides/wait-for-events.mdx` |
| Monitoring | `concepts/real-time.mdx`, `concepts/clickhouse-analytics.mdx`, `concepts/audit-logging.mdx`, `concepts/log-drains.mdx`, `concepts/notifications.mdx`, `concepts/debug-bundles.mdx`, `concepts/slos.mdx`, `guides/audit-events.mdx` |
| Security | `guides/authentication.mdx`, `guides/rbac.mdx`, `guides/security.mdx`, `guides/idempotency.mdx` |
| Integration and operations | `guides/sdk-integration.mdx`, `guides/deployment.mdx`, `guides/self-hosting.mdx`, `guides/private-workers.mdx`, `guides/dashboard.mdx`, `guides/handle-failed-runs.mdx`, `guides/troubleshooting.mdx` |
| SDK and error codes | `sdks/`, and `errors/`: one page for each code the TypeScript SDK links to, server codes included. A new or changed error code of the API or a protocol changes its page. |
| Reference | `api-reference/`, the runtime OpenAPI document at `/reference/openapi.json`, `configuration/environment-variables.mdx`, and `.env.example` |
