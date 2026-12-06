# usage

The Usage module. It records usage meters per project (runs, turns, actions, compute cost,
token cost) in one Postgres table, `usage_daily`, and decides whether a per-project limit from
config lets an operation through. It also records the cost of each completed run, holds the
per-project monthly cost budget check, and serves the cost reads (history, per-project costs,
CSV export). Runs, workers, projects, pipelines, and the REST layer call it; pricing happens
outside Strait, which only exposes the meters and the costs.

## Interface

**Service** (`service.go`, `read.go`), built with `New(Options)`:

- `Admit(ctx, tx, project, meter, amount) (Receipt, error)`: check the project's day and
  month limits for the meter and record the amount, as one step in the caller's transaction.
  This is the write path for anything a limit can refuse.
- `AdmitRun(ctx, tx, RunMeta) (Receipt, error)`: counts one run on the `runs` meter. Every
  run kind counts once (job, pipeline, workflow, child, replay, agent, external). `Attempt > 1`
  and `Repeat` (an idempotency key matched an existing run) count nothing and are never refused.
- `AdmitResource(ctx, tx, project, key, count) error`: before inserting a counted resource
  (jobs, environments, members, log drains, channels, cron schedules, workers, projects).
  `count` must count rows with the same transaction.
- `AdmitCreate(ctx, tx, scope, key) error` (`resource_counts.go`): `AdmitResource` with the
  module's own row count (`CountResource`). `scope` is a project ID, or an organization ID for
  `projects`. With a nil `tx` it uses the service's own connection and the check is not atomic
  with the insert.
- `Record(ctx, tx, project, meter, amount) error`: add usage that already happened, such as
  cost, with no limit check.
- `Check(ctx, project, meter) error`: a cheap pre-check ("would one more be allowed?"). It
  may read a count that is a moment old. It never decides admission.
- `Status(ctx, project, meter) ([]PeriodStatus, error)` and `Tightest`: limit, used, remaining,
  and reset time per period, for the usage headers.
- `Report(ctx, project, from, to) (*Report, error)`: per-meter totals (every meter, zero when
  empty, with its unit) and the daily rows, for the usage API.
- `Limit`, `Concurrency`, `RetentionDays`, `RESTRateLimit`, `MaxDispatchPriority`,
  `PipelineStepLimit`: config lookups that cannot fail.
- `Reconcile(ctx, projects) error`: rebuilds cached counts from Postgres.

**Receipt.** `Admit` returns a `Receipt`. Call `Applied(ctx)` after the transaction commits so
the count cache follows the committed row. Skipping it is safe.

**Seam adapters.** `APILimits` (`seams.go`, `NewAPILimits(svc)`) fills the API's project create,
member assign, and dispatch priority seams (`CheckProjectCreate`, `CheckMemberAssign`,
`CheckDispatchPriority`). `ConnectionLimiter` (`connections.go`, `NewConnectionLimiter(svc, rdb)`)
fills the gRPC worker connection seam: `ReserveConnection` takes a lease in a Redis sorted set
(or in memory without Redis), `RenewConnection` extends it, and the returned release frees it.
Existing connections are never evicted.

**Typed errors** (`errors.go`), each matching a sentinel with `errors.Is` and exposing `Code()`:

| Type | Sentinel | Meaning | REST |
|---|---|---|---|
| `*OverLimitError` | `ErrOverLimit` | a limit refused the call; carries `Kind`, `Meter`, `Limit`, `Used`, `ResetAt` | 429, `limit_exceeded` |
| `*DegradedError` | `ErrServiceDegraded` | the usage store could not answer; unwraps to the cause | 503, `service_degraded` |
| `*BudgetError` (`budget_errors.go`) | `ErrBudgetExhausted`, `ErrBudgetHeld`, `ErrBudgetInvalid` | a project cost budget refused the run; `WithAmounts` adds the budget and the spend | the executor fails the run as a system failure at dispatch |
| `*ConfigError` | none | a limit value in config is invalid; start fails | start error |

**Cost budgets** (`budget.go`, `budget_threshold.go`):

- `BudgetChecker.CheckProjectBudgetLimit(ctx, projectID) error`: refuses when the project's
  budget for the current UTC month is reached and its action is `block` or `reject`. A project
  with no budget (stored as `-1`), a `notify` action, or an empty project ID is allowed. A
  blocking budget fails closed: a store failure returns `*DegradedError`.
- `BudgetChecker.CheckRunBudget(ctx, projectID, jobID) error`: the spend check plus, for a
  blocking budget, an estimate gate. When the job has run history (`WithEstimator`) and spend
  plus the job's average cost is over the budget, the run is refused with
  `ReasonRunEstimateExceedsBudget`. A job with no history, a `notify` budget, or an estimate
  that cannot be read adds no gate.
- `ThresholdNotifier`: emits one event per project, period, and percentage crossed (once each,
  deduplicated in Redis) to a `ThresholdSink`. The server's sink (`NewThresholdDeliverySink`)
  queues one pending `budget.threshold_reached` notification delivery per enabled channel, and
  the notification worker sends it with its own retry. When the sink fails the Redis claim is
  released, so the next check delivers the crossing again.
- `CostService` (`cost_service.go`): `GetCostHistory`, `GetProjectCosts`, `ExportCostCSV`,
  `GetProjectBudget`, and `SetProjectBudget`. `ExportCSV` neutralises spreadsheet formulas.
- `RunCostRecorder` (`cost_recorder.go`): `RecordHTTPRunCost`, `RecordWorkerRunCost`, and
  `RecordRunCost`. Each completed run adds a flat 20 microusd to the `compute_cost` meter in
  `usage_daily` (token cost goes to `token_cost`). The run count is not written here: runs are
  metered once, when the run is created. The write is retried with backoff and deduplicated by
  run ID in Redis and in the durable `billing_cost_events` table, so a retry never double
  counts.

**Limits config** (`limits.go`): `ParseLimits(json)`. Keys: `<meter>_per_day` and
`<meter>_per_month` for each meter, the counted resources (`jobs`, `environments`, `members`,
`log_drains`, `channels`, `cron_schedules`, `workers`), `concurrency`, `run_retention_days`,
`record_retention_days`, `rest_requests_per_minute`, `projects` (live projects per organization),
`max_dispatch_priority` (the highest priority a project may dispatch), and `pipeline_steps` (the
most steps one pipeline may have). A value is a positive integer or
`"unlimited"`. Zero, negative, fractional, non-numeric, and unknown keys fail the load with a
`*ConfigError` that names the key.

**Modes**: `enforce` (default), `warn` (allow and report the breach through `OnBreach`), and
`disabled` (skip the check; meters are still recorded).

## Hides

How limits are checked (advisory locks, windows, which limit is reported), the shape of
`usage_daily`, the count cache and its barrier, and how config is parsed.

## Seams

- **Meter sink** (`Store`): `PGStore` (Postgres, the source of truth) and `MemoryStore` (the
  fake). Real: two adapters.
- **Count cache** (`CacheBackend`): `MemoryCache` and `RedisCache`. Real: two adapters.
- **Cost store** (`CostStore`, `BudgetStore`): `CostPGStore` over Postgres; fakes in tests.
  Hypothetical: one real adapter.

## Edges

Imports `pgx`, `go-redis`, and OpenTelemetry; no other `internal` package. `internal/config`
imports it to validate the limits config at start. `internal/queue` calls it through
`UsageRunAdmission`; `internal/api` calls it through its `UsageReader`, `ResourceLimit`,
`ProjectCreateLimit`, `MemberAssignLimit`, and `DispatchPriorityLimit` seams and serves the cost
routes through `CostService`; `internal/api/grpc` calls the `ConnectionLimiter`;
`internal/scheduler` matches `ErrOverLimit` and `ErrServiceDegraded` from the queue;
`internal/worker` calls the run cost recorder and the budget check through its
`RunCostRecorder` and `RunAdmission` seams; `internal/insights` reads cost rows through
`CostPGStore`. `cmd/strait` builds the service (`newUsageRuntime`) and plugs it in. None of its
types leak a store.

## Data

Owns `usage_daily` (`project_id`, `day`, `meter`, `amount`; PK `project_id, day, meter`;
migration 000346). Writes are upserts in the caller's transaction. It reads no other table:
callers pass a `count` function for counted resources.

Run cost lives in `usage_daily` too (`compute_cost`, `token_cost`, in microusd). The cost reads
join it to `projects` for the organization, and take the per-day run count from `job_runs`.
`usage_records` is gone (migration 000348 moves its rows into `usage_daily` and drops it).
`billing_cost_events` stays: it is the durable dedup for the cost recorder and `store/runs.go`
and `store/cost_analytics.go` still read it. The budget columns of `project_quotas` are separate
from the meters.

## Where it is plugged in

- **Run admission** (`internal/queue/run_admission.go`): `UsageRunAdmission` is the queue's
  `RunAdmission` hook. `PgQueQueue.Enqueue`, `EnqueueInTx`, and `EnqueueBatch` call it after
  the run insert and in the same transaction, so every path that creates a run counts it once
  and a rolled back insert rolls back the meter: REST trigger and bulk trigger, replay, SDK
  spawn and continuation, cron, the batch flusher, debounce, the outbox flusher (which creates
  the run at flush time), and the workflow engine. Retries (`Attempt > 1`) are not counted. A
  batch is admitted per project, all or nothing, and only for the runs the insert kept. A run
  that waits on its dependencies is stored by the trigger handler without the queue, so that
  handler calls the same hook (`ServerDeps.RunAdmission`).
- **API seams** (`cmd/strait/usage.go`): project create, member assign, and dispatch priority
  through `APILimits`; counted-resource creates (environments, log drains, channels, jobs,
  cron schedules) through `Server.admitCreate`, which uses the per-request transaction so the
  count and the insert are serialized per project; the pipeline step limit through
  `PipelineStepLimit`.
- **Errors**: `*OverLimitError` is 429 `limit_exceeded` with `kind`, `limit`, `current`,
  `reset_at`, and `Retry-After`; `*DegradedError` is 503 `service_degraded`. Cron skips a fire
  that a limit refuses; the debounce poller drops it (and reschedules on an outage); the outbox
  flusher quarantines a refused row and retries on an outage; the batch flusher leaves the
  buffered items in place.
- **Read and headers**: `GET /v1/usage/meters` returns totals, daily rows, and the standing
  against each limit. Authenticated project responses carry `X-Usage-Meter`, `X-Usage-Limit`,
  `X-Usage-Remaining`, and `X-Usage-Reset` (seconds) for the tightest run limit, and none when
  the project has no run limit.
- **Request limits**: the `rest_requests_per_minute` value for a project is its request limit.
  It replaces the quota and default project limits, is shared by every key of the project, and
  a key limit may lower it for that key but never raise it. A project with no value keeps the
  existing quota and default behavior.
- **Worker connections**: `ConnectionLimiter` gates the gRPC stream registration for the
  `workers` limit.

## How it works

1. A caller opens its transaction and calls `AdmitRun` (or `Admit`, `AdmitResource`) with it.
2. With no limit for the project and meter, the amount is added and the call returns. No lock
   is taken.
3. With a limit, the call takes `pg_advisory_xact_lock` on the project and meter, sums the
   current UTC day and month from `usage_daily`, and refuses with `*OverLimitError` when
   `used + amount > limit`. Otherwise it adds the amount.
4. The caller commits or rolls back. The meter and the row it counts live or die together.
5. After commit the caller calls `Receipt.Applied`, which moves the cached counts.

## Invariants and gotchas

- Boundary: the call that reaches the limit is allowed; the next is refused. Lowering a limit
  below current usage keeps existing rows and refuses new ones.
- Periods are the UTC calendar day and month. Counted resources have no period.
- A project with no limit, and no instance default, is never limited. `"unlimited"` for one
  project overrides a default.
- Hard limits fail closed: a store failure in enforce mode returns `*DegradedError`. In warn
  mode a failed check lets the call through. A failed meter write is always an error so the
  caller rolls back.
- The count cache never decides a limit. It has a TTL, a per-project generation barrier that
  rejects a load that started before a write, and a Redis script that adds only to an existing
  key. `Reconcile` repairs drift.
- A retry or an idempotent repeat must not call `Admit` for a new run: pass `Attempt` and
  `Repeat` to `AdmitRun`.
- The project create and member assign checks run before the insert in a separate step, so two
  creates at the limit can both pass. They guard against runaway creation and are not a hard
  cap. Environment, log drain, channel, job, and cron schedule creates are atomic when the
  request has its transaction; without one (unit tests, internal callers) they are guards too.
- A run that waits on dependencies is metered when created and not again when released. If its
  insert fails after the meter was written outside a transaction, the count is one high until
  `Reconcile` and the next day boundary; with the request transaction it rolls back cleanly.
- The finish-time cost write is separate from run creation: a run counts on the `runs` meter
  even if it never finishes, and its cost lands on `compute_cost` only when it completes.
- Amounts are whole `int64` and never negative. Sums saturate at the largest `int64` in the
  store, in the Postgres upsert, and in the reads, so a runaway value cannot wrap into a
  negative total or fail a read.
- A cost record needs a run ID: `RunCostRecorder` refuses an empty one with `ErrRunIDRequired`,
  because the idempotency key is built from it.
- The budget period is the UTC calendar month, summed from `usage_daily` days. A month's last
  day is not part of the next month's spend. A project's own timezone is not used.
- `MemoryStore` ignores transactions and locks. Rollback and concurrency are proved against
  Postgres.
- The limit config is read once at start. Counts live in Postgres, so a config reload never
  changes them.

## Testing

Unit tests use `MemoryStore`, `MemoryCache`, and miniredis, with a fake clock (`Options.Now`).
Integration tests (`-tags integration`) run `PGStore` against Postgres: rollback, concurrent
admission at limit minus one, and counted-resource races. The cost side uses an in-memory
`CostStore` and `BudgetStore` fake and miniredis. Scenario ID prefix: `USE`
(also `CFG`, `REST`, and `RUNS` rows where the test names them).

## Changing it

A new meter needs a constant in `meter.go`, the `usage_daily_meter_check` constraint in a new
migration, a unit, the limits keys (they derive from `allMeters`), and this README. A new
limit key goes in `limits.go`, the env var docs, and `.env.example`. A change to a typed
error changes the REST mapping, OpenAPI, and the glossary.
