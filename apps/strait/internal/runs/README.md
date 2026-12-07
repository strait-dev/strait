# runs

This module owns how a run comes into being and is the interface to runs by tenant scope. The API,
the cron scheduler, the debounce poller, the batch flusher and event dispatch create runs through
`Triggerer`, so one set of rules decides whether a trigger creates a run.

## Interface

- `Triggerer.Trigger(ctx, TriggerRequest)` creates the run or returns the one that already holds its
  idempotency key (`TriggerResult.Existing`). `Run.Status` decides the path: `waiting` is stored
  without the queue, anything else is enqueued.
- `Triggerer.Existing(ctx, jobID, key)` is the same key lookup, for a caller that must answer a
  repeated trigger before it runs its own admission checks.
- `Triggerer.CheckDeadLetterLimit(ctx, projectID, jobID)` is for sources that accept a trigger now
  and create the run later.
- `CheckJob(job)` is the job-state rule: disabled before paused.
- `Service` adds `Get`, `List` and `Cancel`, each by `store.TenantScope`.

Errors: `ErrInvalidTrigger` (as `*InvalidTriggerError` with `job_disabled` or `job_paused`),
`ErrLimitReached`, `ErrDeadLetterFull` (an `ErrLimitReached`), `ErrJobNotFound`, `ErrRunNotFound`.
A queue refusal (throttled, usage limit) passes through unchanged.

A caller must know:

- An idempotency key holds for 24 hours from the first trigger, and longer while its run is
  unfinished or ended `expired`. A repeated key returns the first run whatever the new body says,
  also when that run ended in `dead_letter` or `canceled`.
- With a nil store, `Trigger` returns `domain.ErrIdempotencyConflict` for a held key. Schedule,
  debounce and batch sources derive their keys, so a held key means the run was already created.
- `TriggerRequest.Tx` makes the run commit with the caller's other writes.
- Limits checked against counts (rate limit, quotas) stay with the caller, which holds the locks
  that make them exact.

## Hides

How a key is claimed, and that a waiting run is inserted without a ready event.

## Seams

- `Queue`: the PgQue queue in production, fakes in tests. Real.
- `TriggerStore`, `RunStore`, `DeadLetterStore`: `*store.Queries` in production, fakes in tests.
  Real.

## Edges

Imports `domain` and `store`. Imported by `api` and `scheduler`.

## Data

Writes `runs` and `trigger_keys` through the queue and `store`. Reads dead-letter counts.

## How it works

1. `CheckJob`, when the caller passes the job.
2. The dead-letter cap, unless the trigger was accepted earlier. A held key still replays its run.
3. A waiting run claims its key, runs `Admit` and is inserted, in one transaction. Any other run is
   enqueued; the queue claims the key in the insert transaction.
4. A key conflict resolves to the run that holds the key.

## Invariants and gotchas

- The key row and the run commit together. A rolled back trigger leaves no key behind.
- The model of the key claim is in `specs/triggers`.
- The dead-letter cap refuses triggers only under `DLQ_OVERFLOW_POLICY=reject`. The wiring leaves
  the limit unset under `drop_oldest`.

## Testing

Unit tests use fake stores and queues. Integration tests (`integration` tag) use PostgreSQL and the
real queue. Scenario IDs are `RUNS-*`.

## Changing it

Update the callers in `api` and `scheduler`, this README, `docs/architecture/run-lifecycle.md`, and
`specs/triggers` when the key rule changes.
