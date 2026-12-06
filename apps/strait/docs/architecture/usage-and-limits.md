# Usage and limits

How a run, a create, and a REST request meet a per-project limit. Words come from the
[glossary](../glossary.md). The module itself is documented in
[`internal/usage/README.md`](../../internal/usage/README.md); this file covers what crosses
modules.

## What exists

- **Usage meters** are counted per project per UTC day in `usage_daily`: `runs`, `turns`,
  `actions`, `compute_cost`, `token_cost`. Cost meters are integer microusd. A run counts once
  whatever its kind (job, pipeline, workflow, child run, replay, agent, external). Retries,
  steps, and idempotent repeats do not count. A run that ends in dead letter still counts.
- **Usage limits** come from the `USAGE_LIMITS` config, loaded once at start. There are no
  plans, tiers, or entitlements in Strait; pricing lives outside the repo and reads the meters
  through the API.
- A project with no limit in config, and no instance default, has no limit. The meter is still
  recorded.

## How callers use it

**A run is triggered.** The trigger path opens the transaction that inserts the run, calls
`usage.AdmitRun` with it, then inserts the run. When a limit refuses, the caller returns the
`*OverLimitError` and nothing was written. When the insert fails, the transaction rolls back and
the meter with it. An idempotency-key match skips the call (`RunMeta.Repeat`).

**A counted resource is created.** The create path opens a transaction and calls
`usage.AdmitResource` with a `count` function that counts rows in that transaction, then inserts.
An advisory lock on the project and resource serializes two creates at limit minus one.

**A request is rate limited.** `usage.RESTRateLimit(project, keyLimit)` resolves the project
value first, the instance default second, and clamps a per-key limit to the project value. No
value means no throttling.

**Cost is recorded.** `usage.Record` adds cost after the fact in the caller's transaction, with
no refusal.

**A run is dispatched.** The executor's `RunAdmission` seam calls
`usage.BudgetChecker.CheckProjectBudgetLimit` before the run executes. A project whose monthly
cost budget is reached, with action `block` or `reject`, has the run failed as a system failure
with a budget error class. A `notify` budget never blocks. After a completed run the executor's
`RunCostRecorder` seam adds a flat cost row (`usage.RunCostRecorder`). Budgets, run cost rows,
and the cost reads (`/v1/analytics/costs`, project costs, CSV export) are separate from the
`usage_daily` meters: they read `usage_records`, `billing_cost_events`, and `project_quotas`.

## Failure rules

Hard limits fail closed, and so does a blocking cost budget. If the usage store cannot answer, `Admit` and `AdmitResource` return
`*DegradedError` (REST 503 `service_degraded`) and the caller writes nothing. `warn` mode lets
the call through and reports the breach; `disabled` mode skips the check but still records.

## Errors to HTTP

| Error | Status | Body |
|---|---|---|
| `*usage.OverLimitError` | 429 | `code=limit_exceeded`, `kind`, `limit`, `current`, `reset_at` |
| `*usage.DegradedError` | 503 | `code=service_degraded` |

## Counts and caching

`Check` and the usage headers read counts through a short-lived cache (memory or Redis).
Admission never reads it. Postgres `usage_daily` is the source of truth; `Reconcile` rebuilds
the cache.
