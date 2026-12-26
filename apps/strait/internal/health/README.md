# health

Decides what `/health`, `/health/ready` and the ops listener's `/readyz` answer. `cmd/strait`
registers the checks, and `rest` samples them.

## Interface

- `Registry`: the checks of one process. `Register` is safe while a sampler runs.
- `Checker`: a name and a `Check(ctx)`. `NewCriticalChecker(name, false, ...)` makes a failure
  report `degraded` instead of `down`; a plain `Checker` is critical.
- `Sampler`: runs the registry on its own schedule, from `Start` to `Stop`. A pass that panics is
  reported and the next one runs.
  - `Last` reads the newest verdict without waiting. Liveness uses it.
  - `Verdict` waits for the first pass until its context ends. Readiness uses it.
  - A verdict older than two passes is `down`, with the component `health_sampler`.

## Hides

How often checks run, and that a probe never runs one.

## Seams

`Checker` is a real seam: the database, Redis, audit, worker pool and queue depth checks are its
adapters.

## Edges

Imports no other internal package. Imported by `rest` and `cmd/strait`.

## Data

None of its own. The checks passed in read PostgreSQL and Redis.

## How it works

1. `Start` runs all checks at once under one deadline, then again every interval.
2. The result replaces the previous one. A change of overall status is logged once.
3. A probe reads that result.

## Invariants and gotchas

- Only the database check is critical. Redis, the queue and the audit tables are shared by every
  node, so a critical check on one would take them all out of rotation together.
- The database check runs on a connection kept for it (`connectProbeDatabase`), so a full request
  pool does not fail it.
- A check must honor its context. One that does not stalls the sampler, and the verdict turns
  stale and `down`.
- A check's cost must not grow with the data: the queue depth check stops counting at its
  threshold.
- `strait_health_sample_age_seconds` is the age of what probes are reading.

## Testing

Fake checkers and a fake clock. Scenario IDs are `REST-135` to `REST-137` and `REST-166` to
`REST-170`.

## Changing it

A new check says whether it is critical and gets a row in `apps/docs/operations/health-readiness.mdx`.
