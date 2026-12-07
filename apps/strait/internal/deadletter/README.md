# deadletter

Owns when work is dead-lettered and how many dead letters are kept. The executor, the reaper,
the worker plane, the cost budgets and trigger admission ask it about runs; the event relay, the
webhook and notification workers, the audit replay loop and the SIEM drain ask it about their
own queues.

## Interface

- `Limits{MaxPerJob, MaxPerProject, Policy}`: the run caps, from `config.DeadLetterLimits`. A
  maximum of zero or less is no cap; a policy other than `Reject` is `DropOldest`.
- `Limits.RefusesTrigger(ctx, counter, projectID, jobID)`: true while `Reject` has a full cap.
  A count that fails is returned, so a trigger is not admitted unchecked.
- `NewCap(store, limits, logger).Target(ctx, run, runError)`: the state a run with no attempt
  left ends in, and the error to record. Call it before every move to `dead_letter`. A nil
  `*Cap` always answers `dead_letter`.
- `Cap.In(store)`: the same cap counting and hiding inside the caller's transaction.
- `Cap.AdmitDeadLetters(ctx, scopes)` then `Cap.TrimDeadLetters(ctx, entered)`: the cap for runs
  that are moved together. Admit before the move, trim after it. Each reads once and writes at
  most once, whatever the number of runs.
- `TurnedAway(runError)`: the state and error of a run `AdmitDeadLetters` did not admit.
- `Counter`, `Store`: what the caps read and write. `*store.Queries` is both.
- `Exhausted(attempts, limit)`: whether a delivery is dead.
- `ReclaimAbandoned(attempts, limit)`: whether an audit dead letter is no longer replayed.
  Zero never abandons; a negative limit takes `AuditReclaimAttempts`.
- `OutboxAttempts`, `AuditReclaimAttempts`, `SIEMFailureCapacity`: the limits no one configures.

## Hides

The order the caps are checked in, which dead letter makes room, and what a failed check does.

## Seams

`Store`: `*store.Queries` in production, the transaction of `usage.BudgetTx` for a budget stop,
fakes in tests. Real.

## Edges

Imports `domain`. Imported by `config`, `api`, `api/grpc`, `runs`, `usage`, `worker`,
`scheduler`, `events`, `webhook`, `notification`, `logdrain` and `cmd/strait`.

## Data

No tables of its own. `Store` counts and hides `runs` rows through `internal/store`, where
`DeadLetterQueuedSQL` says which dead letters are still in the queue.

## How it works

1. The job cap is counted, then the project cap. A cap that is zero is not counted.
2. With room, the run is dead-lettered.
3. A full cap under `DropOldest` hides the job's oldest dead letter, then dead-letters the run.
4. A full cap under `Reject` ends the run `failed`, with `dlq overflow` at the front of its error.

For a batch, `Reject` is decided on the depths read before the move, counting each run it admits.
`DropOldest` reads after the move, rewinds by the runs that entered, and hides what the same runs
would have hidden one at a time.

## Invariants and gotchas

- A failed count or hide dead-letters the run. Losing the cap is better than losing its end.
- The count and the move are two statements, so runs that end together can pass a cap by as
  many as there are of them.
- A batch under `DropOldest` is over its cap between the move and the trim, and stays over it if
  the process stops there.
- `DropOldest` hides the job's oldest dead letter even when the project cap is the full one. A
  job with none hides nothing, and the project grows past its cap.

## Testing

Unit and fuzz tests with a fake store. A batch is compared with one run at a time over random
caps and depths. Scenario IDs are `RUNS-142`, `RUNS-236`, `EVT-061`,
`EVT-096` and `EVT-177`.

## Changing it

Update the callers, this README, `docs/architecture/run-lifecycle.md` and, when a rule a user
can see changes, `apps/docs`.
