# usage

The Usage module. It records usage meters per project (runs, turns, actions, compute cost,
token cost) in one Postgres table, `usage_daily`, and decides whether a per-project limit from
config lets an operation through. Runs, workers, projects, pipelines, and the REST layer
call it; pricing happens outside Strait, which only exposes the meters.

## Interface

**Service** (`service.go`, `read.go`), built with `New(Options)`:

- `Admit(ctx, tx, project, meter, amount) (Receipt, error)`: check the project's day and
  month limits for the meter and record the amount, as one step in the caller's transaction.
  This is the write path for anything a limit can refuse.
- `AdmitRun(ctx, tx, RunMeta) (Receipt, error)`: counts one run on the `runs` meter. Every
  run kind counts once (job, pipeline, workflow, child, replay, agent, external). `Attempt > 1`
  and `Repeat` (an idempotency key matched an existing run) count nothing and are never refused.
- `AdmitResource(ctx, tx, project, key, count) error`: before inserting a counted resource
  (jobs, environments, members, log drains, channels, cron schedules, workers). `count` must
  count rows with the same transaction.
- `Record(ctx, tx, project, meter, amount) error`: add usage that already happened, such as
  cost, with no limit check.
- `Check(ctx, project, meter) error`: a cheap pre-check ("would one more be allowed?"). It
  may read a count that is a moment old. It never decides admission.
- `Status(ctx, project, meter) ([]PeriodStatus, error)` and `Tightest`: limit, used, remaining,
  and reset time per period, for the usage headers.
- `Report(ctx, project, from, to) (*Report, error)`: per-meter totals (every meter, zero when
  empty, with its unit) and the daily rows, for the usage API.
- `Limit`, `Concurrency`, `RetentionDays`, `RESTRateLimit`: config lookups that cannot fail.
- `Reconcile(ctx, projects) error`: rebuilds cached counts from Postgres.

**Receipt.** `Admit` returns a `Receipt`. Call `Applied(ctx)` after the transaction commits so
the count cache follows the committed row. Skipping it is safe.

**Typed errors** (`errors.go`), each matching a sentinel with `errors.Is` and exposing `Code()`:

| Type | Sentinel | Meaning | REST |
|---|---|---|---|
| `*OverLimitError` | `ErrOverLimit` | a limit refused the call; carries `Kind`, `Meter`, `Limit`, `Used`, `ResetAt` | 429, `limit_exceeded` |
| `*DegradedError` | `ErrServiceDegraded` | the usage store could not answer; unwraps to the cause | 503, `service_degraded` |
| `*BudgetError` (`budget_errors.go`) | `ErrBudgetExhausted`, `ErrBudgetHeld`, `ErrBudgetInvalid` | cost budget outcomes | defined for budgets |
| `*ConfigError` | none | a limit value in config is invalid; start fails | start error |

**Limits config** (`limits.go`): `ParseLimits(json)`. Keys: `<meter>_per_day` and
`<meter>_per_month` for each meter, the counted resources (`jobs`, `environments`, `members`,
`log_drains`, `channels`, `cron_schedules`, `workers`), `concurrency`, `run_retention_days`,
`record_retention_days`, and `rest_requests_per_minute`. A value is a positive integer or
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

## Edges

Imports `pgx`, `go-redis`, and OpenTelemetry; no other `internal` package. `internal/config`
imports it to validate the limits config at start. Other modules call it; none of its types
leak a store.

## Data

Owns `usage_daily` (`project_id`, `day`, `meter`, `amount`; PK `project_id, day, meter`;
migration 000346). Writes are upserts in the caller's transaction. It reads no other table:
callers pass a `count` function for counted resources.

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
- `MemoryStore` ignores transactions and locks. Rollback and concurrency are proved against
  Postgres.
- The limit config is read once at start. Counts live in Postgres, so a config reload never
  changes them.

## Testing

Unit tests use `MemoryStore`, `MemoryCache`, and miniredis, with a fake clock (`Options.Now`).
Integration tests (`-tags integration`) run `PGStore` against Postgres: rollback, concurrent
admission at limit minus one, and counted-resource races. Scenario ID prefix: `USE`
(also `CFG`, `REST`, and `RUNS` rows where the test names them).

## Changing it

A new meter needs a constant in `meter.go`, the `usage_daily_meter_check` constraint in a new
migration, a unit, the limits keys (they derive from `allMeters`), and this README. A new
limit key goes in `limits.go`, the env var docs, and `.env.example`. A change to a typed
error changes the REST mapping, OpenAPI, and the glossary.
