# usage

The Usage module. It records usage meters per project (runs, turns, actions, compute cost, token cost,
reported cost) in `usage_daily` and decides whether a per-project limit from config lets an operation
through. It also records the cost of each run that made a call in a ledger, enforces cost budgets and releases
the runs they hold, and serves the cost reads (history, per-project costs, CSV export). Runs, workers,
projects, pipelines and the REST layer call it. Pricing happens outside Strait, which only exposes the
meters and the costs; see [usage and limits](../../docs/architecture/usage-and-limits.md) for the
product view.

## Interface

**Service** (`service.go`, `read.go`), built with `New(Options)`:

- `Admit(ctx, tx, project, meter, amount) (Receipt, error)`: check the day and month limits and record the
  amount, as one step in the caller's transaction. This is the write path for anything a limit can refuse.
- `Prepare(ctx, project, meter, amount) (*Count, ok, error)`: the same admission when nothing has to be read
  to decide it (a leased slice, or no limit). The caller makes `Count.Write()` part of the statement that
  writes what is counted, then calls `Count.Done`. `ok` false, or `Done` false (the lease was taken back),
  means the caller calls `Admit`.
- `AdmitResource` and `AdmitCreate(ctx, tx, scope, key)`: before inserting a counted resource (jobs,
  environments, members, log drains, channels, cron schedules, workers, projects, event triggers).
  `scope` is a project id, or an organization id for `projects`. With a nil `tx` the check is not atomic with
  the insert. `Admit` and `AdmitResource` publish `usage.limit_reached` from the call that uses up a limit.
- `AdmitSubscription(ctx, tx, project, source)`: `AdmitResource` for one more subscription of an event
  source. The count is the source's, the lock the project's (`specs/subscription-cap`). The API answers its
  refusal with `409`, not `429`.
- `AdmitStoredEvents(ctx, tx, project)` and `StoredEvents(ctx, tx, project)`: the `stored_events` limit of the
  routes that store an event, read from `project_event_counts` (migration 000111) and taken without a lock, so
  sends under way together may pass the limit by a few events. A refusal is `*OverLimitError` (REST `429`).
- `Record(ctx, tx, project, meter, amount)`: add usage that already happened, such as cost, with no check.
- `Check`, `Status`, `Tightest`, `Report`: reads. `Check` is a cheap pre-check and never decides admission.
  `Report` is exact: it includes what leases have not flushed.
- `Limit`, `Concurrency`, `RetentionDays`, `RESTRateLimit`, `MaxDispatchPriority`, `PipelineStepLimit`:
  config lookups that cannot fail. `Reconcile(ctx, projects)` rebuilds cached counts from Postgres.
- `RunLeases(ctx)`: while it runs, `Admit` counts most calls on a slice of the limit that this node leased.
  `cmd/strait` runs it in every mode. Without it every call is decided in the database.
- `Receipt.Applied(ctx)` after the transaction commits moves the count cache to the committed row; skipping
  it is safe.

**Typed errors** (`errors.go`, `budget_errors.go`), each matching a sentinel with `errors.Is`:
`*OverLimitError` (`ErrOverLimit`, REST `429 limit_exceeded`), `*DegradedError` (`ErrServiceDegraded`, `503
service_degraded`), `*BudgetError` (`ErrBudgetExhausted` ends the run `non_retryable`, `ErrBudgetHeld` pauses
it, `ErrBudgetInvalid` is 400) and `*ConfigError` (a bad limit in config; start fails).

**Budgets** (`budgets.go`, `budget_admission.go`, `budget_holds.go`), built with
`NewBudgets(NewPGBudgetStore(queries), logger)`; a nil `*Budgets` admits every run.

- `Admit(ctx, RunClaim)`: decide a claimed run before it is called. Nil reserves its expected cost.
  A claim of a workflow run sets `RunClaim.WorkflowID` in place of `JobID`: it is checked at each call against
  the project and organization budgets, its reservation and hold name the workflow, and the call's end settles
  it under `WorkflowCallChargeKey(run, claim)` (`store.WorkflowCallEnd.Charge`).
  A held workflow run that a release or an approval queues gets its ready event in that transaction
  (`store.Queries.AnnounceQueuedWorkflowRun`, under `RunInTxAnnouncingWorkflows`).
- `ReportRunCost(ctx, scope, CostReport)`: record the total a running run says it has cost and apply its
  per-run budgets. `block` ends the run in `dead_letter` as `non_retryable` (through `WithDeadLetterCap`, in
  the same transaction), `hold` pauses it, `warn` only announces. A report for another claim, or for a run
  that is not running, waiting or paused, is `store.ErrRunConflict`.
- `SetProjectBudget`, `SetOrgBudget` and their list and delete forms, `ProjectMonth`, `OrgTimezone`.
- `ListHolds`, `Approve(ctx, scope, runID, approver)`, `BudgetApprover`, and `ReleaseHeld(ctx)`, which
  queues held runs whose budgets have room again. `WithEstimator` also stops a run whose job's average cost
  no longer fits; `WithThresholds` reports 80, 90 and 100 percent crossings.
- `ThresholdNotifier` sends one event per project, period and percentage, deduplicated in Redis; the
  server's sink queues a `budget.threshold_reached` notification delivery per channel.

**Cost** (`cost_recorder.go`, `cost_service.go`): `RunCostRecorder` (`RecordHTTPRunCost`,
`RecordWorkerRunCost`, `RecordRunCost`, `SweepOwed`) and `CostService` (`GetCostHistory`, `GetProjectCosts`,
`ExportCostCSV`, which neutralises spreadsheet formulas). `reported_cost` is shown on its own and is never
in spend totals.

**Seam adapters:** `APILimits` (`NewAPILimits(svc)`) fills the API's project create, member assign and
dispatch priority seams.

**Gateway limits** (`gateway_limits.go`, `connections.go`, `gateway_limits_callbacks.go`), built with
`NewGatewayLimits(svc, store)`: the limits of worker streams, their messages and `serve()` callbacks, from the
project's settings, else `USAGE_LIMITS`, else the built-in value, always answered from memory.
`Refresh(ctx)` reads the settings of the projects in use again; `cmd/strait` runs it every
`GatewayLimitsRefreshInterval`.

- `ConnectionLimiter` fills the gRPC worker connection seam. `ReserveConnection` takes a lease in the Redis sorted
  sets of the project and of the API key (or in memory without Redis) in one script, and returns the stream's
  message limit with it. `RenewConnections` renews many in one pipelined call. Existing connections are never
  evicted.
- `slotLine` (`connection_line.go`) carries the reservations and the returns that wait at the same moment in one
  call, one call at a time and 500 at most, so a storm of connects uses one Redis connection. Projects take turns
  for the places of a call. A caller that leaves before the answer has its place given back by the next call,
  never earlier (`specs/streamquota`). When Redis does not answer a call, everyone who was in line when it began
  is refused with it, so nobody waits longer than two calls. The line has no goroutine: a waiting caller carries
  the next call.
- `CallbackLimiter.Admit(ctx, project)` counts one `serve()` callback on the project's own token bucket. It is
  tested with a fake caller; no route calls it yet.

**Limits config** (`limits.go`, types in `domain/usage_limits.go`): `domain.ParseUsageLimits(json)` from
`USAGE_LIMITS`. It takes a project by its public id (`prj_...`) and refuses any other key; `ParseLimits` does not
check the key and is for tests.
Keys are `<meter>_per_day` and `<meter>_per_month`, the counted resources, `concurrency`,
`run_retention_days`, `record_retention_days`, `rest_requests_per_minute`, `projects`,
`max_dispatch_priority`, `pipeline_steps`, `subscriptions_per_source`, `stored_events`, `workers_per_key`,
`worker_messages_per_second` and `serve_callbacks_per_second`. A value is a positive integer or
`"unlimited"`; anything else, and any unknown key, fails the load with a `*ConfigError` naming the key.
`subscriptions_per_source` (100), `stored_events` (1,000,000), `workers` (1000), `workers_per_key` (100), `worker_messages_per_second` (200) and
`serve_callbacks_per_second` (200) have a built-in value, used when neither the project nor `default` sets them. The user-facing table is on the
[environment variables page](../../../docs/configuration/environment-variables.mdx). `USAGE_ENFORCEMENT` is
`enforce` (default), `warn` (allow, report the breach through `OnBreach`) or `disabled` (skip the check,
still record).

## Hides

How limits and budgets are checked (advisory locks, windows, reservations, which limit is reported), the
shape of the tables, the count cache and its barrier, and how config is parsed.

## Seams

- **Meter sink** (`Store`): `PGStore` (Postgres, the source of truth) and `MemoryStore` (the fake). Real. Only
  `PGStore` leases.
- **Count cache** (`CacheBackend`): `MemoryCache` and `RedisCache`. Real.
- **Gateway settings** (`GatewayLimitStore`): `store.Queries`, and a fake in tests.
- **Callback bucket** (`CallbackBucket`): `ratelimit.RedisRateLimiter`, and a fake in tests.
- **Cost store** (`CostStore`) and **budget store** (`BudgetData`, `BudgetTx`): one real adapter each over
  `store.Queries`, and fakes in tests. Hypothetical.

## Edges

Imports `store`, `domain`, `publicid`, `deadletter`, `pgx`, `go-redis` and OpenTelemetry. `internal/queue` calls it
through `UsageRunAdmission` and `UsageRunCounter`; `internal/rest` through its `UsageReader`,
`ResourceLimit`, `ProjectCreateLimit`, `RetentionLimit` and `DispatchPriorityLimit` seams and the cost
and budget routes; `internal/workers` calls the `ConnectionLimiter`; `internal/worker` calls the cost
recorder through its `RunCostRecorder` seam; `internal/insights` reads cost rows through `CostPGStore`;
`cmd/strait` builds the service (`newUsageRuntime`) and adapts `Budgets.Admit` to the worker's
`RunAdmission` seam.

## Data

Migrations `000008_usage`, `000023_cost_budget_counters`, `000024_usage_leases`, `000055_run_cost_owed`,
`000056_usage_lease_shards`, `000058_usage_daily_shards`, `000059_cost_budget_counter_shards` and
`000067_gateway_limits` (columns of `project_settings`). The queries
live in `store/cost_*.go` and take a scope.

| Table | Holds |
|---|---|
| `usage_daily` | One total per `project_id, day, meter`, kept as up to 16 rows (`shard`) so that completions of one project do not wait for one row. Add the rows of a key to read its total. |
| `usage_leases`, `usage_lease_shards` | The slices nodes hold: what each may still count, and what it has counted and not flushed, over 64 shard rows. |
| `billing_cost_events` | The cost ledger: one row per charge key, so a repeat does nothing; budgets sum it. |
| `run_cost_owed` | The debt of a finished run whose cost has not been written. |
| `cost_budgets`, `cost_reservations` | One budget per owner, scope and period; what each claimed run is expected to cost until its cost lands. |
| `cost_budget_counters`, `cost_budget_counter_shards` | Per day or month budget, what the window spent and reserved when seeded, and the changes since over up to 16 shard rows. |
| `cost_holds`, `cost_budget_breaches` | Why a run is paused, the claim generation the hold left it at, and which budgets a person approved; which budget was announced for which period. |

Meter writes are upserts or lease row updates in the caller's transaction and publish no event.
`organizations.timezone` says where an organization budget's days and months begin; a project budget uses
the project's `timezone`.

## How it works

1. A caller opens its transaction and calls `Admit` (or `AdmitResource`) with it.
2. When the node holds a lease with enough left, or the meter has no limit, `Admit` adds the amount to one of
   the lease's rows (or `usage_daily`) in the caller's transaction and returns. No lock is taken.
3. Otherwise the call takes `pg_advisory_xact_lock` on the project and meter, reads what the UTC day and
   month have counted and what is leased out, and refuses with `*OverLimitError` when `used + amount >
   limit`. When the amount fits the limit but not beside the leased slices, it takes the slices back first.
4. The caller commits or rolls back; the meter and the row it counts live or die together. After commit,
   `Receipt.Applied` moves the cached counts.

### Leases

A node leases a slice of a limit, spends it by writing its own lease rows, flushes counts into `usage_daily`
every second, returns idle slices after 5 s, and loses a lease that is not renewed within 30 s (the reaper
takes it back). A refill gives at most one eighth of what is left, up to 1024, and never from the last
stretch of a limit (one percent, between 64 and 1024), so every call near a limit and every call against a
limit of 64 or less is decided one at a time in the database. `LeaseOptions` tunes the intervals.
`specs/usagelease` models the protocol.

### The cost ledger and the debt row

A run that made a call adds its flat cost to `compute_cost` once, however it ends (token cost goes to
`token_cost`); the run count is metered once, at creation. Every store statement that moves a run to a final
state also writes its cost (`store/run_charge.go`):

- **Settled inline.** When no budget of the run's project or organization applies and the run holds no
  reservation, the move inserts the ledger row under the recorder's key and adds to the day's meter, so the
  cost commits with the move. `RunMove.Charge.Settled` tells the worker, and the recorder skips the run.
- **Debt row.** Otherwise the move writes `run_cost_owed`, and the recorder's write (which also settles the
  run's reservation) deletes it in its transaction. One transaction of two round trips after its begin:
  `CostBudgetsForRun` reads the run's job and budgets, and `SettleCostCounted` writes the ledger row, the
  meters, the debt delete and the reservation delete in one statement, and reads the counters it counted into.
- **`SweepOwed`** records the cost of a debt older than 30 s (`owedCostGrace`): what a cancel, a timeout, the
  reaper or a budget stop leaves under a budget, and what a worker killed after the move and before its own
  write leaves. It skips the Redis claim, whose holder may be the dead process, and relies on the ledger key.
  `cmd/strait` runs it every 30 s on nodes that execute runs.
- The recorder's write is retried with backoff and deduplicated by run id in Redis and by the ledger key.
  Model: `specs/runcost`.

### The budget gate

A day or month budget is decided from its counter, never by summing the ledger. Which day or month that is, and
the date a cost is written with, follow the database clock read with the budgets (`CostBudgetSet.Now`). What a budget has used is the
counter row plus the sum of its shard rows, clamped at zero. A claim that no budget stops is one conditional
write under a lock of its own per budget (`cost_admit:`, taken organization first) that no cost ever takes,
so claims against one budget take turns only for that write and every claim sees every reservation
committed before it. Spend passes a limit by less than one run's cost, except when a person approves a held
run or a claim holder that lost its run still records its call. Triggers on `billing_cost_events` and
`cost_reservations` keep the counters, adding to shard `mod(pg_backend_pid(), 16)` and never reading one back.
A shard row holds a change and may be negative. The counter row changes only when it is seeded (the first
claim of a new window, a timezone change or a new budget sums that window of the ledger once, and drops the
budget's shards); the ledger is the record, and a counter may be deleted at any time. Every writer holds the
budget owner's seed lock shared; seeding and deleting hold it exclusive. A reservation counts while its claim
is current and the run is working, and for one minute (`BudgetCostGrace`) after it ends. `ReleaseHeld` runs
every 15 s in `engine` and `all` modes. Model: `specs/budgets`.

## Invariants and gotchas

- **Boundary:** the call that reaches the limit is allowed; the next is refused. Lowering a limit below
  current usage keeps existing rows and refuses new ones. Periods are the UTC calendar day and month;
  counted resources have no period. A project with no limit and no instance default is never limited.
- **Read the committed total through `PGStore.Used` or `Daily`** (`Report`, `Status`, the usage API): they add
  `usage_daily` and the unflushed lease rows in one statement. `usage_daily` alone is behind by up to a
  flush interval (1 s), or a lease lifetime (30 s) after a node dies. A read that returns one row of a key is
  wrong: sum by `project_id, day, meter`. Only the cost meters are read from `usage_daily` directly.
- **A lease is never trusted by itself.** Spending it writes to its rows, and a taken-back lease has none, so
  the call is decided in the database. Safety does not depend on clocks. A `warn` limit is always checked in
  the database.
- **Hard limits fail closed.** A store failure in enforce mode returns `*DegradedError`; in warn mode a failed
  check lets the call through and leaves the caller's transaction usable: a run is checked by one function that
  returns its failure (`usage_check_counts`, `store.Queries.CountUsageToCheck`), and a create or a stored event
  behind a savepoint. A failed meter write is always an error so the caller rolls back.
- **The count cache never decides a limit.** It has a TTL, a mark that rejects a load which a
  write overtook (kept only while the load runs), and a Redis script that adds only to an existing key.
- **A run is counted where it is created, by the queue** (`queue.UsageRunAdmission`, `internal/queue`), or, for the
  child of a workflow's invoke, by the timer batch that starts it (`queue.UsageChildMeter`), and nowhere else: one `Admit` of the `runs` meter for a job run or a workflow run, whatever started it. A retry, a step and an
  idempotent repeat create no run, so they count nothing and a used up limit never refuses them. A pipeline run
  counts nothing; the job runs of its steps do.
- **Project create and member assign checks are guards, not hard caps:** they run before the insert in a
  separate step. Counted-resource creates are atomic when the request has its transaction.
- **Cost reports are totals per claim**, keyed by run and claim generation, and record only the difference.
  The run token names the attempt and claim, so a report from a replaced execution is refused with
  `store.ErrRunConflict`. The setting `max_reported_cost_per_run_microusd` caps what one run reports over
  all claims; a report past it returns `*RunCostCapError` and writes nothing. It is a guard against unit
  mistakes, not a budget. A report adds cost no reservation covered, so only a per-run budget stops a run
  that is working.
- **Amounts are whole `int64` and never negative.** Sums saturate at the largest `int64`.
  `RunCostRecorder` refuses an empty run id with `ErrRunIDRequired`.
- **Budget days and months begin at midnight in the project's timezone,** or the organization's for an
  organization budget; a timezone that cannot be loaded fails the check rather than falling back to UTC. A
  budget is breached once what it has used reaches the limit, so a limit of zero blocks every run.
- **A failed budget check lets a run through only when every budget that applies to it only warns.**
  Otherwise the worker queues the run again after 5 s, doubling to 5 min per failure in a row, spending no
  attempt (`admission_failures` in the run metadata).
- **Organization budget amounts are left out of errors and events,** because they cover projects the caller
  may not read. A cost is recorded for every project; the ledger row of a project without an organization
  has an empty `org_id`.
- **`MemoryStore` ignores transactions and locks.** Rollback and concurrency are proved against Postgres.
- **The limit config is read once at start.** Counts live in Postgres. Only the gateway limits have project
  settings on top, which need no restart.
- **A gateway limit that cannot be read is never unlimited:** the last known value stays, and a project that
  was never read has the configured or built-in value. Only `"unlimited"` in config lifts one; zero in the
  settings is refused by the database.
- **`warn` and `disabled` mode keep the built-in gateway limits as a guard.** They refuse past the larger of the
  configured and the built-in value, so switching limits off does not open the gateway.
- **A Redis outage refuses new worker streams and ends no open one.**
- **A message limit under 50 a second counts as 50,** so that a heartbeat behind a flood of log lines arrives
  within the worker's lease.

### Failure modes and recovery

- A process killed after a run's final move and before its cost write leaves `run_cost_owed`; `SweepOwed`
  writes it.
- A node that dies holding a lease leaves counts in its shard rows; the reaper takes the lease back and
  `usage_daily` catches up within 30 s.
- A budget counter that drifts or is deleted is seeded again from the ledger at the next claim.
- Lease and cache drift is repaired by `Reconcile` and the next day boundary.

### Tuning

| Variable | Default | Effect |
|---|---|---|
| `USAGE_LIMITS` | empty | The limits JSON. |
| `USAGE_ENFORCEMENT` | `enforce` | `enforce`, `warn` or `disabled`. |

Lease intervals (`LeaseOptions`, defaults 1 s tick, 30 s TTL, 5 s idle) are not environment variables.
Capacity effects of leases and shards are in [capacity](../../docs/perf/capacity.md) and the ledger
([sysbench ledger](../../test/loadtest/sysbench/ledger/README.md)); do not copy them here.

## Testing

Unit tests use `MemoryStore`, `MemoryCache`, miniredis and a fake clock (`Options.Now`), and in-memory
`CostStore` and `BudgetData` fakes. Integration tests (`-tags integration`) run `PGStore` against Postgres:
rollback, concurrent admission at limit minus one, counted-resource races, concurrent budget claims, hold
release and the events. `TestRunCostKilledAfterResult` in `internal/crash` kills the worker right after a result, with and without a
budget, so both the inline settle and the debt row are covered. Models: `specs/usagelease`, `specs/budgets`, `specs/runcost`,
`specs/streamquota`, `specs/connlease`. Scenario ID prefix: `USE`
(also `CFG`, `REST` and `RUNS` rows where the test names them).

## Changing it

A new meter needs a constant in `domain/usage_meter.go`, the `usage_daily_meter_check` constraint in a new
migration, a unit, the limits keys (they derive from the meter list), and this README. A new limit key goes in
`domain/usage_limits.go`, the env var docs and `.env.example`. A change to a typed error changes the REST
mapping, OpenAPI and the glossary. A change to how a slice is leased, flushed or taken back changes
`specs/usagelease` first; to how a budget is decided or a hold released, `specs/budgets` first; to how a
finished run's cost is written, `specs/runcost` first (`make specs`).

What not to do: do not read `usage_daily` or a budget counter as one row; do not sum the ledger to decide a
claim; do not take the `cost_admit:` lock from a cost write; do not let a retry call `Admit` for a new run;
do not write a meter outside the caller's transaction; and do not put a project id on a metric label.
