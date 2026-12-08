# usage

The Usage module. It records usage meters per project (runs, turns, actions, compute cost,
token cost, reported cost) in one Postgres table, `usage_daily`, and decides whether a per-project limit from
config lets an operation through. It also records the cost of each completed run, enforces cost
budgets and releases the runs they hold, and serves the cost reads (history, per-project costs,
CSV export). Runs, workers, projects, pipelines, and the REST layer call it; pricing happens
outside Strait, which only exposes the meters and the costs.

## Interface

**Service** (`service.go`, `read.go`), built with `New(Options)`:

- `Admit(ctx, tx, project, meter, amount) (Receipt, error)`: check the project's day and
  month limits for the meter and record the amount, as one step in the caller's transaction.
  This is the write path for anything a limit can refuse.
- `Prepare(ctx, project, meter, amount) (*Count, ok, error)` (`count.go`): the same admission
  when nothing has to be read to decide it (a leased slice, or no limit). The caller makes
  `Count.Write()` part of the statement that writes what is counted, then calls `Count.Done`.
  `ok` false, or `Done` false (the lease was taken back), means the caller calls `Admit`.
- `RunLeases(ctx) error` (`lease.go`): while it runs, `Admit` counts most calls on a slice of
  the limit that this node leased, with one statement and no lock. It refills slices, flushes
  counts into `usage_daily` every second, returns idle slices, reaps the leases of dead nodes,
  and gives everything back when `ctx` ends. `cmd/strait` runs it in every mode. Without it every
  call is decided in the database. `Options.Leases` tunes the intervals.
- `AdmitRun(ctx, tx, RunMeta) (Receipt, error)`: counts one run on the `runs` meter. Every
  run kind counts once (job, pipeline, workflow, child, replay, agent, external). `Attempt > 1`
  and `Repeat` (an idempotency key matched an existing run) count nothing and are never refused.
- `AdmitResource(ctx, tx, project, key, count) error`: before inserting a counted resource
  (jobs, environments, members, log drains, channels, cron schedules, workers, projects, event
  triggers).
  `count` must count rows with the same transaction. `Admit` and `AdmitResource` publish
  `usage.limit_reached` from the call that uses up a limit; `AdmitResource` only when the caller
  passes a transaction.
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
  empty, with its unit) and the daily rows, for the usage API. Exact: it includes what leases
  have not flushed.
- `Limit`, `Concurrency`, `RetentionDays`, `RESTRateLimit`, `MaxDispatchPriority`,
  `PipelineStepLimit`: config lookups that cannot fail.
- `Reconcile(ctx, projects) error`: rebuilds cached counts from Postgres.

**Receipt.** `Admit` returns a `Receipt`. Call `Applied(ctx)` after the transaction commits so
the count cache follows the committed row. Skipping it is safe.

**Seam adapters.** `APILimits` (`seams.go`, `NewAPILimits(svc)`) fills the API's project create,
member assign, and dispatch priority seams (`CheckProjectCreate`, `CheckMemberAssign`,
`CheckDispatchPriority`). `ConnectionLimiter` (`connections.go`, `NewConnectionLimiter(svc, rdb)`)
fills the gRPC worker connection seam: `ReserveConnection` takes a lease in a Redis sorted set
(or in memory without Redis), `RenewConnections` extends many of them in one pipelined call, and
the returned release frees one.
Existing connections are never evicted.

**Typed errors** (`errors.go`), each matching a sentinel with `errors.Is` and exposing `Code()`:

| Type | Sentinel | Meaning | REST |
|---|---|---|---|
| `*OverLimitError` | `ErrOverLimit` | a limit refused the call; carries `Kind`, `Meter`, `Limit`, `Used`, `ResetAt` | 429, `limit_exceeded` |
| `*DegradedError` | `ErrServiceDegraded` | the usage store could not answer; unwraps to the cause | 503, `service_degraded` |
| `*BudgetError` (`budget_errors.go`) | `ErrBudgetExhausted`, `ErrBudgetHeld`, `ErrBudgetInvalid` | a cost budget stopped or held a run, or a definition is invalid; lists every breached budget | invalid is 400; exhausted ends the run `non_retryable`; held pauses it |
| `*ConfigError` | none | a limit value in config is invalid; start fails | start error |

**Cost budgets** (`budgets.go`, `budget_admission.go`, `budget_holds.go`), built with
`NewBudgets(NewPGBudgetStore(queries), logger)`; a nil `*Budgets` admits every run.

- `Admit(ctx, RunClaim) error`: decide a claimed run before it is called. Nil reserves the run's
  expected cost; `ErrBudgetExhausted` means a `block` budget is breached; `ErrBudgetHeld` means
  the run was moved to `paused` for a person.
- `ReportRunCost(ctx, scope, CostReport) (CostReportResult, error)`: record the total a running
  run says it has cost and apply its per-run budgets to everything it spent: `block` ends the run
  in `dead_letter` as `non_retryable`, `hold` pauses it, `warn` only announces. A `block` stop
  applies the dead-letter cap given to `WithDeadLetterCap`, inside the same transaction. `internal/api`
  serves it as `POST /sdk/v1/runs/{runID}/cost`. A report for another attempt, or for a run that
  is not running, waiting, or paused, is `store.ErrRunConflict`.
- `SetProjectBudget`, `ListProjectBudgets`, `DeleteProjectBudget`, `ProjectMonth`: project and
  job budgets. `SetOrgBudget`, `ListOrgBudgets`, `DeleteOrgBudget`, `OrgTimezone`,
  `SetOrgTimezone`: organization budgets. The API checks who may call which.
- `ListHolds`, `Approve(ctx, scope, runID, approver)`: the held runs. `BudgetApprover` says
  whether the approver may pass the project's budgets, the organization's, or both; it must
  cover every budget holding the run, and one without the project's acts only on a run an
  organization budget holds.
- `ReleaseHeld(ctx)`: queue held runs whose budgets have room again. `cmd/strait` runs it every
  15 s in `worker` and `all` modes; several nodes may run it at once.
- `WithEstimator`: also stop a run whose job's average cost no longer fits in what a budget has
  left. A job with no history, or an estimate that cannot be read, adds nothing.
- `WithThresholds`: report 80, 90, and 100 percent of project and job day and month budgets.

- `ThresholdNotifier`: emits one event per project, period, and percentage crossed (once each,
  deduplicated in Redis) to a `ThresholdSink`. The server's sink (`NewThresholdDeliverySink`)
  queues one pending `budget.threshold_reached` notification delivery per enabled channel, and
  the notification worker sends it with its own retry. When the sink fails the Redis claim is
  released, so the next check delivers the crossing again.
- `CostService` (`cost_service.go`): `GetCostHistory`, `GetProjectCosts`, and
  `ExportCostCSV`. `ExportCSV` neutralises spreadsheet formulas. Project costs and the CSV show
  the `reported_cost` meter on its own (`reported_cost_microusd`, `reported_cost_usd`); spend and
  totals never include it. History has the same `reported_cost_microusd` field per day.
- `RunCostRecorder` (`cost_recorder.go`): `RecordHTTPRunCost`, `RecordWorkerRunCost`, and
  `RecordRunCost`. Each completed run adds a flat 20 microusd to the `compute_cost` meter in
  `usage_daily` (token cost goes to `token_cost`). The run count is not written here: runs are
  metered once, when the run is created. The write is retried with backoff and deduplicated by
  run ID in Redis and in the durable `billing_cost_events` table, so a retry never double
  counts. A store that names a run's organization from its project in the statement that writes
  the ledger row (`CostPGStore`, through `OrgFromProject`) is not asked for it first. A cost is
  one transaction of two round trips after its begin: `CostBudgetsForRun` reads the run's job and
  its budgets, and `SettleCostCounted` writes the ledger row, the meters, the run's debt and its
  reservation delete in one statement and reads the counters it counted into. The statement that
  moves a run to a final state also writes its cost (`store.RunMove.CostOwed`): when no budget of
  the run's project or organization applies and the run holds no reservation, it inserts the
  ledger row under the recorder's key and adds to the day's meter, so the cost commits with the
  move and the recorder, told by `CostOwed.Settled`, skips the run. Otherwise it writes the debt
  in `run_cost_owed`, and the write that records the cost deletes it in the same transaction.
  `SweepOwed` records the cost of a debt older than 30 seconds, which only
  a process killed after the move and before the write leaves; it skips the Redis claim, whose
  holder may be the dead process, and relies on the ledger key. `cmd/strait` runs it every 30
  seconds on nodes that execute runs. The model is in `specs/runcost`.

**Limits config** (`limits.go`, with the types in `domain/usage_limits.go`): `ParseLimits(json)`. Keys: `<meter>_per_day` and
`<meter>_per_month` for each meter, the counted resources (`jobs`, `environments`, `members`,
`log_drains`, `channels`, `cron_schedules`, `workers`, `event_triggers`), `concurrency`, `run_retention_days`,
`record_retention_days`, `rest_requests_per_minute`, `projects` (live projects per organization),
`max_dispatch_priority` (the highest priority a project may dispatch), and `pipeline_steps` (the
most steps one pipeline may have). A value is a positive integer or
`"unlimited"`. Zero, negative, fractional, non-numeric, and unknown keys fail the load with a
`*ConfigError` that names the key. `event_triggers` counts only the open event waits of job runs,
not those of workflow steps.

**Modes**: `enforce` (default), `warn` (allow and report the breach through `OnBreach`), and
`disabled` (skip the check; meters are still recorded).

## Hides

How limits and budgets are checked (advisory locks, windows, reservations, which limit is
reported), the shape of the tables, the count cache and its barrier, and how config is parsed.

## Seams

- **Meter sink** (`Store`): `PGStore` (Postgres, the source of truth) and `MemoryStore` (the
  fake). Real: two adapters. Only `PGStore` leases.
- **Count cache** (`CacheBackend`): `MemoryCache` and `RedisCache`. Real: two adapters.
- **Cost store** (`CostStore`): `CostPGStore` over Postgres; a fake in tests. Hypothetical: one
  real adapter.
- **Budget store** (`BudgetData`, `BudgetTx`): `NewPGBudgetStore` over `store.Queries`; a fake
  in tests. Hypothetical: one real adapter.

## Edges

Imports `store`, `domain`, `deadletter`, `pgx`, `go-redis`, and OpenTelemetry. `internal/queue` calls it through
`UsageRunAdmission`; `internal/api` calls it through its `UsageReader`, `ResourceLimit`,
`ProjectCreateLimit`, `MemberAssignLimit`, and `DispatchPriorityLimit` seams and serves the cost
routes through `CostService` and the budget routes through its `BudgetService` seam;
`internal/api/grpc` calls the `ConnectionLimiter`;
`internal/scheduler` matches `ErrOverLimit` and `ErrServiceDegraded` from the queue;
`internal/worker` calls the run cost recorder through its `RunCostRecorder` seam, and `cmd/strait`
adapts `Budgets.Admit` to its `RunAdmission` seam; `internal/insights` reads cost rows through
`CostPGStore`. `cmd/strait` builds the service (`newUsageRuntime`) and the budgets, and plugs
them in.

## Data

Migrations `000008_usage`, `000023_cost_budget_counters`, `000024_usage_leases`, and `000059_cost_budget_counter_shards`. The queries live in
`store/cost_*.go` and take a scope.

| Table | Holds |
|---|---|
| `usage_daily` | one total per `project_id, day, meter`, kept as up to 16 rows (`shard`), one per connection shard, so that completions of one project do not wait for one row: add the rows of a key to read its total, which every read here does; Strait's run price is `compute_cost`, cost a run reports about itself is `reported_cost` (never priced), in microusd |
| `usage_leases`, `usage_lease_shards` | the slices nodes hold: what each may still count against the limit, and what it has counted and not yet flushed, spread over 64 rows; a transaction counts on the row of its connection and never looks for another, so only two connections that share a row wait for each other |
| `billing_cost_events` | the cost ledger: one row per charge key, which makes a repeat do nothing; budgets sum it. Its `compute_cost_microusd` column is the amount of any row; `execution_mode` `reported` marks a run's own report |
| `cost_budgets` | one budget per owner, scope, and period |
| `cost_reservations` | what each claimed run is expected to cost until its cost is recorded |
| `cost_budget_counters` | per day or month budget, what its current window had spent and had reserved against it when it was seeded |
| `cost_budget_counter_shards` | per budget and shard (up to 16), the changes counted since: add them to the counter row for what the window has spent and what is reserved |
| `cost_holds` | why a run is paused, and which budgets a person approved it to pass |
| `cost_budget_breaches` | which budget was announced for which period and limit |

Meter writes are upserts, or lease row updates, in the caller's transaction, and publish no
event. The cost reads join `usage_daily` to `projects` for the organization, and take the
per-day run count from `runs`. Counted resources are counted through a function the caller passes.
`organizations.timezone` says where an organization budget's days and months begin; a project
budget uses the project's `timezone` setting.

## Where it is plugged in

- **Run admission** (`internal/queue/run_admission.go`): `UsageRunAdmission` is the queue's
  `RunAdmission` hook, and `UsageRunCounter` the same count for one run, made by the run insert
  itself. `PgQueQueue.Enqueue`, `EnqueueInTx`, and `EnqueueBatch` count after or with the
  insert and in the same transaction, so every path that creates a run counts it once
  and a rolled back insert rolls back the meter: REST trigger and bulk trigger, replay, SDK
  spawn and continuation, cron, the batch flusher, debounce, the outbox flusher (which creates
  the run at flush time), and the workflow engine. Retries (`Attempt > 1`) are not counted. A
  batch is admitted per project, all or nothing, and only for the runs the insert kept. A run
  that waits on its dependencies is stored by the trigger handler without the queue, so that
  handler calls the same hook (`ServerDeps.RunAdmission`).
- **API seams** (`cmd/strait/usage.go`): project create, member assign, and dispatch priority
  through `APILimits`; counted-resource creates (environments, log drains, channels, jobs,
  cron schedules) through `Server.admitCreate`, which uses the per-request transaction so the
  count and the insert are serialized per project; the SDK calls that open an event wait
  through `Server.admitEventTrigger`, in the transaction that writes the wait; the pipeline step
  limit through `PipelineStepLimit`.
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
2. When the node holds a lease with enough left (or the meter has no limit), `Admit` adds the
   amount to one of the lease's rows in the caller's transaction and returns. No lock is taken.
3. Otherwise, with no limit for the project and meter, the amount is added to `usage_daily`.
4. Otherwise the call takes `pg_advisory_xact_lock` on the project and meter, reads what the
   current UTC day and month have counted and what is leased out, and refuses with
   `*OverLimitError` when `used + amount > limit`. When the amount fits the limit but not beside
   the leased slices, it takes the slices back first. Otherwise it adds the amount.
5. The caller commits or rolls back. The meter and the row it counts live or die together.
6. After commit the caller calls `Receipt.Applied`, which moves the cached counts.

A refill, in the node's own transaction under the same lock, gives at most one eighth of what
is left, up to 1024, and never from the last stretch of a limit: one percent of it, at least 64
and at most 1024. So every call near a limit, and every call against a limit of 64 or less, is
decided one at a time in the database. `specs/usagelease` models the protocol.

## Invariants and gotchas

- Boundary: the call that reaches the limit is allowed; the next is refused. Lowering a limit
  below current usage keeps existing rows and refuses new ones.
- The committed total of a meter is `usage_daily` plus the unflushed lease rows. Read it through
  `PGStore.Used` or `Daily` (`Report`, `Status`, the usage API), which read both in one
  statement. `usage_daily` alone is behind by up to one flush interval (1 s), or by a lease's
  lifetime (30 s) after a node dies. Only the cost meters are read from `usage_daily` directly,
  and they are written with `Record`, which does not lease.
- A `usage_daily` total is the sum of its shard rows (migration `000058_usage_daily_shards`). A read
  that returns one row of a key is wrong; sum by `project_id, day, meter`. A writer adds to the
  shard `mod(pg_backend_pid(), 16)` and never reads one back.
- A lease is never trusted by itself: spending it writes to its rows, and a lease that was taken
  back has none, so the call is decided in the database. Safety does not depend on clocks.
- A node can hold room a limit has that it is not using. That never refuses a call: the exact
  check takes the slices back before it refuses.
- A `warn` limit is always checked in the database, because the warning needs the exact count.
- A rolled back caller leaves its part of the slice unused on the node until the lease is
  returned.
- Lease metrics: `strait_usage_lease_admissions_total` (`path` is `lease` or `database`),
  `strait_usage_lease_refills_total` (`outcome`), `strait_usage_lease_returns_total` (`reason`
  is `drain`, `idle`, `expired`, or `revoked`).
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
- A cost report is a total per claim of the run, keyed by the run and its claim generation, and
  records only the difference. A later claim runs the work again and reports from zero, and the
  per-run budget counts every claim.
- The project setting `max_reported_cost_per_run_microusd` caps what one run reports over all
  its claims. A report past it returns `*RunCostCapError` and writes nothing, so it also stops
  no budget from being passed: it is a guard against mistakes of unit, not a budget.
- A report adds cost that no reservation covered, so a day or month budget can be passed by what
  running runs report. Only a per-run budget stops a run that is working.
- The run token names the attempt and the claim generation it was handed. A report from an
  execution that a later claim replaced, or from a run that is no longer running, is refused with
  `store.ErrRunConflict` and records nothing; the costs of the claims of one run are kept apart by
  claim generation in the ledger key.
- Amounts are whole `int64` and never negative. Sums saturate at the largest `int64` in the
  store, in the Postgres upsert, and in the reads, so a runaway value cannot wrap into a
  negative total or fail a read.
- A cost record needs a run ID: `RunCostRecorder` refuses an empty one with `ErrRunIDRequired`,
  because the idempotency key is built from it.
- Usage limit periods are UTC. Budget days and months begin at midnight in the project's
  timezone, or the organization's for an organization budget. A timezone that cannot be loaded
  fails the check rather than falling back to UTC.
- A budget is breached once what it has used reaches the limit, so a limit of zero blocks every
  run. A per-run budget reported against mid-run is breached once the run's spend passes it.
- A day or month budget is decided from its counter, never by summing the ledger. What a budget
  has used is the counter row plus the sum of its rows in `cost_budget_counter_shards` (migration
  `000059_cost_budget_counter_shards`), clamped at zero. A claim that no budget stops is one
  conditional write, made under a lock of its own per budget (`cost_admit:`, taken organization
  first) that no cost ever takes, so claims against one budget take turns only for that write and
  every claim sees every reservation committed before it. What claimed runs have reserved counts.
  Spend passes a limit by less than one run's cost, except when a person approves a held run or a
  claim holder that lost its run still records the cost of its call. The model is in
  `specs/budgets`.
- Triggers on `billing_cost_events` and `cost_reservations` keep the counters, so a deleted run,
  a purge, and any other writer count. They add to the shard row `mod(pg_backend_pid(), 16)` of
  each budget and never read one back, so two costs wait for each other only when their
  connections share a shard. A shard row holds a change, which may be negative: a reservation
  deleted on another connection than the one that wrote it leaves a negative reserved on one
  shard and a positive on the other. The counter row changes only when it is seeded. The ledger
  is the record: a counter may be deleted at any time and is seeded again from it at the next
  claim, and seeding drops the budget's shards. Every writer holds the budget owner's seed lock
  shared, and seeding and deleting a budget hold it exclusive, so a seed made while costs arrive
  misses none and no shard is written for a counter that is going.
- A cost that used up a budget is announced from the counters that the cost was counted into, read
  after the write in the same transaction. Two costs that pass a limit together on different
  shards may each read a total under it, so the announcement can wait for the next cost; the
  claims that follow are refused on the sum either way.
- A counter covers one window. The first claim of a new day or month, or after a timezone change
  or a new budget, seeds it by summing that window of the ledger once. Reads of what a budget has
  spent (`ListProjectBudgets`, `ProjectMonth`, the cost reads) sum the ledger, not the counter.
- A reservation that no longer counts stays on the counter until the sweep removes it, or until a
  claim that it would refuse expires it first.
- A reservation counts while the claim it was taken for is current and the run is working, and
  for one minute (`BudgetCostGrace`) after it ends, so a cost still on its way is not forgotten.
- A `warn` budget never stops a run, and a failed check lets a run through only when every
  budget that applies to it only warns. Otherwise the executor does not call the run: it queues
  it again after 5 s, doubling up to 5 min for each further failure in a row, spending no
  attempt, until the check works or the run expires. `internal/worker` counts the failures in the
  run metadata (`admission_failures`).
- Organization budget amounts are left out of errors and events, because they cover projects the
  caller may not read.
- A cost is recorded for every project, with or without an organization, so project and job
  budgets fill. The ledger row of a project without one has an empty `org_id`.
- `MemoryStore` ignores transactions and locks. Rollback and concurrency are proved against
  Postgres.
- The limit config is read once at start. Counts live in Postgres, so a config reload never
  changes them.

## Testing

Unit tests use `MemoryStore`, `MemoryCache`, and miniredis, with a fake clock (`Options.Now`).
Integration tests (`-tags integration`) run `PGStore` against Postgres: rollback, concurrent
admission at limit minus one, counted-resource races, concurrent budget claims, hold release,
and the events. The cost side uses in-memory `CostStore` and `BudgetData` fakes and miniredis. Scenario ID prefix: `USE`
(also `CFG`, `REST`, and `RUNS` rows where the test names them).

## Changing it

A new meter needs a constant in `domain/usage_meter.go` (aliased in `meter.go`), the `usage_daily_meter_check` constraint in a new
migration, a unit, the limits keys (they derive from the meter list), and this README. A new
limit key goes in `domain/usage_limits.go`, the env var docs, and `.env.example`. A change to a typed
error changes the REST mapping, OpenAPI, and the glossary. A change to how a slice is leased,
flushed, or taken back changes `specs/usagelease` first. A change to how a budget is decided
or a hold released changes `specs/budgets` first (`make specs`).
