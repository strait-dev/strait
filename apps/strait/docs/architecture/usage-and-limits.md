# Usage and limits

How a run, a create, and a REST request meet a per-project limit or a cost budget. Words come from the
[glossary](../../../../GLOSSARY.md). The module itself is documented in
[`internal/usage/README.md`](../../internal/usage/README.md); this file covers what crosses
modules.

## What exists

- **Usage meters** are counted per project per UTC day in `usage_daily`: `runs`, `turns`,
  `actions`, `compute_cost`, `token_cost`, `reported_cost`. Cost meters are integer microusd.
  `reported_cost` is what runs said they spent themselves: budgets count it and pricing never
  charges for it. A run counts once whatever its kind (job, pipeline, workflow, child run,
  replay, agent, external). Retries, steps, and idempotent repeats do not count. A run that ends
  in dead letter still counts.
- **Usage limits** come from the `USAGE_LIMITS` config, loaded once at start. There are no
  plans, tiers, or entitlements in Strait; pricing lives outside the repo and reads the meters
  through the API.
- A project with no limit in config, and no instance default, has no limit, except where a limit has
  a built-in value (`domain.BuiltinUsageLimit`). The meter is still recorded.
- **Gateway limits** are the worker streams of a project and of an API key, the messages of a
  stream, and the `serve()` callbacks of a project. `usage.GatewayLimits` takes each from the
  project's `project_settings` row, else `USAGE_LIMITS`, else the built-in value.
- **Workflow limits** are settings of the project: the steps one run may save (1,000, at most 10,000), the branches
  of one parallel or select (200, at most 1,000), and how long the cleanups of a run may take (5 minutes, from 1
  minute to 1 hour). `store.WorkflowRunLimits` reads them, and a cached `store.ProjectQuota` has them too.
- **Cost budgets** are set through the API and stored in `cost_budgets`. A budget caps what an
  organization, a project, or a job spends per run, per day, or per month, and says what happens
  once it is used up: `block`, `hold`, or `warn`.

## How callers use it

**A run is triggered.** The queue counts each run it creates (`queue.UsageRunAdmission`, which calls
`usage.Admit` for the `runs` meter) in the transaction that inserts the run. When a limit refuses,
the caller returns the `*OverLimitError` and nothing was written. When the insert fails, the
transaction rolls back and the meter with it. An idempotency-key match, a retry and a step create
no run, so they count nothing. A pipeline run counts nothing either: the job runs of its steps do.

Every node runs `usage.Service.RunLeases`, so most triggers are counted on a slice of the limit
that the node leased from Postgres, with one statement and no lock. The last stretch of a limit
is decided one call at a time, and a node that stops gives its slices back; a node that dies has
them taken back when they expire. `usage_daily` follows the leases within a second; the meter
reads below are exact.

**A counted resource is created.** The create path opens a transaction and calls
`usage.AdmitResource` with a `count` function that counts rows in that transaction, then inserts.
An advisory lock on the project and resource serializes two creates at limit minus one.
A project may also hold a `max_jobs` setting, which `store.CreateJobWithinLimit` enforces the same
way and with the same answer; a project without one creates jobs with no lock and no count.

**A request is rate limited.** `usage.RESTRateLimit(project, keyLimit)` resolves the project
value first, the instance default second, and clamps a per-key limit to the project value. No
value means no throttling.

**Cost is recorded.** `usage.Record` adds cost after the fact in the caller's transaction, with
no refusal.

**A run is dispatched.** The executor's `RunAdmission` seam calls `usage.Budgets.Admit` with
the claimed run before the call. A run with no budget passes without a write. Otherwise one
statement checks what each budget has used (recorded cost plus what other claimed runs have
reserved) on the budget's counter (the row in `cost_budget_counters` plus the sum of its rows in
`cost_budget_counter_shards`), under a per-budget lock that only claims take, and reserves the run's expected
cost if no budget is breached. Only a breached budget opens a transaction, which expires the
reservations that no longer count, checks again, and decides:

| Result | Effect on the run | Executor |
|---|---|---|
| no breached budget, or only `warn` | its expected cost is reserved in `cost_reservations` | calls the endpoint |
| a `hold` budget is breached | moved to `paused`, with a row in `cost_holds` | stops without touching it (`worker.ErrRunHeld`) |
| a `block` budget is breached | none yet | ends it in `dead_letter` with `failure_reason` `non_retryable` (`worker.ErrRunRefused`) |
| budgets cannot be read or written | none | does not call it: queues it again for 5 s later, doubling up to 5 min while the check keeps failing, spending no attempt, unless every budget only warns (then it calls the endpoint) |

**Cost is recorded.** When a run reaches a final state, the statement that moves it also writes a
debt row in `run_cost_owed`. The executor's `RunCostRecorder` seam then writes the flat cost
(`usage.RunCostRecorder`), and a sweep on every node that executes runs writes it for a debt that
a killed process left, so a kill between the result and the cost loses nothing. One transaction adds the ledger row in `billing_cost_events`, adds
to the `compute_cost` meter in `usage_daily`, drops the run's reservation, and announces each
budget that the cost used up. Triggers add each ledger row and reservation to the budget's
shard row for the writing connection in the same transaction, so costs of one project do not wait
for one counter row; a counter is filled from the ledger, by the time of each row, when its day or
month begins. A run's cost takes four round trips and seven statements without a budget, and
one more statement with one: the budgets and the run's job are read together, and the ledger
row, the meters, the run's debt and reservation deletes, and the counters read are one batch.
The ledger stays the record. The organization
cost reads (history, project costs, CSV export, anomalies) sum the `usage_daily` cost meters;
`/v2/analytics/costs` and its trends read ClickHouse and have no Postgres form. Reported cost is a separate field
in every one of these reads, never part of a priced total, and a spike in it raises an anomaly
alert of its own.
`usage.Record` adds usage that already happened in the caller's transaction, with no refusal.

**A running run reports cost.** `POST /v2/sdk/runs/{run_id}/cost`, authenticated by the run
token, calls `usage.Budgets.ReportRunCost` with the total this execution has spent. One
transaction takes the run row, records the difference to what the claim has
reported (a ledger row with `dispatch_mode` `reported`, on the `reported_cost` meter), announces
each budget used up, and applies the per-run budgets: `block` moves a running run to
`dead_letter`, `hold` moves it to `paused`. The executor's later write for that call then finds
the run moved and changes nothing. A report that would take the run's reported cost, over all its
claims, past the project setting `max_reported_cost_per_run_microusd` is refused
(`run_cost_cap_exceeded`) and records nothing.

**A held run is released.** `POST /v2/cost-holds/{run_id}/approve` lets the run pass the budgets
that held it; a budget that blocks still applies at its next claim. A sweep in `engine` and `all`
modes (`usage.Budgets.ReleaseHeld`, every 15 s) queues held runs whose budgets have room again,
because a limit was raised, a budget removed, or a new period began. Either way the run is queued
once. A run of a paused pipeline run is not queued: an approval is recorded and the resume queues the run,
and the sweep waits for the resume (`specs/pipelinepause`).

**A project is read.** `GET /v2/usage/meters?project_id=...&from=...&to=...` returns the
per-meter totals, the daily rows, and the standing against each configured limit (`usage.Report`
and `usage.Status`). Authenticated project responses add `X-Strait-Usage-Meter`,
`X-Strait-Usage-Limit`, `X-Strait-Usage-Remaining`, and `X-Strait-Usage-Reset` for the tightest
run limit. A project with no run limit gets none.

**A run is created.** Every creation path ends in the queue, whose `RunAdmission` hook
(`queue.UsageRunAdmission`) calls `usage.Admit` on the `runs` meter after the run insert and in
the same transaction. The one path that stores a run without the queue, a run waiting on its
dependencies, calls the same hook in the trigger handler. Retries are not counted. See the
usage module README for how each caller treats a refusal.

**A counted resource is created.** The environment, log drain, notification channel, job, and
cron schedule create handlers call `usage.AdmitCreate` with the request's own transaction. The
two SDK calls that open an event wait (wait-for-event and an awaited spawn) call it for
`event_triggers` in the transaction that writes the wait, which counts the waits job runs still
hold open; waits a pipeline step opens are neither counted nor refused.

**A worker connects.** Right after authentication the gateway calls
`usage.ConnectionLimiter.ReserveConnection`, the only count of worker streams. One Redis script checks
the project and the API key and takes a lease in both ([specs/streamquota](../../specs/streamquota/README.md)).
The connects that wait at the same moment share one call to Redis, in which the projects take turns.
The reservation carries the stream's message limit, which `internal/workers/interceptors_limits.go`
enforces from memory for each message. The first connect of a project reads its settings; every gateway
reads the settings of the projects it serves again every 10 seconds. A read that fails keeps the last
known limits, or those of a project with no setting. The columns are for the operator: no API writes
them, so a project cannot raise its own limits.

**A serve() handler calls back.** `usage.CallbackLimiter` gives each project a token bucket in Redis, apart
from its REST requests and its worker messages. No route uses it yet.

## Events

Each is written to the outbox in the transaction that makes the change, so a rollback publishes
nothing. None carries a payload, an output, or a secret. Adding to a meter publishes nothing:
read the meters through the API.

| Topic | When | Payload |
|---|---|---|
| `usage.limit_reached` | an admission uses up a usage limit | `project_id`, `limit_key`, `limit`, `window` |
| `budget.breached` | a budget is first found breached for its period and limit | `budget_id`, `scope`, `period`, `on_breach`, `project_id`, `run_id`, and, except for organization budgets, `limit_microusd` and `spent_microusd` |

## Failure rules

Hard limits fail closed, and so do cost budgets that block or hold. If the usage store cannot
answer, `Admit` and `AdmitResource` return `*DegradedError` (REST 503 `service_degraded`) and the
caller writes nothing. `warn` mode lets the call through, also when the check fails, and reports a breach; `disabled` mode
skips the check but still records. For the gateway limits both modes keep refusing past the larger
of the configured and the built-in value. The mode applies to usage limits, not to cost budgets, which
each carry their own `on_breach`.

## Errors to HTTP

| Error | Status | Body |
|---|---|---|
| `*usage.OverLimitError` | 429 | `code=limit_exceeded`, `kind`, `limit`, `current`, `reset_at` |
| `*usage.DegradedError` | 503 | `code=service_degraded` |

## Counts and caching

`Check` and the usage headers read counts through a short-lived cache (memory or Redis).
Admission never reads it. Postgres `usage_daily` is the source of truth; `Reconcile` rebuilds
the cache.
