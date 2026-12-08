# Run retention

## Promise

Retention never deletes an unfinished run, a trigger that repeats an idempotency key inside its
window never starts a second run, and an unfinished run keeps the row that deduplicates its ready
event.

## What each action stands for

| Action | Code |
|---|---|
| `Finish` | a run reaches a final state and gets `finished_at` |
| `Replay` | only when the in-place replay constant is on, a mutation: the dead-letter requeue in place an earlier version of the code did. The code now creates a new run without the key (`newReplayRun`, `internal/api/replay.go`), so the first run stays final |
| `Pick` | `store.ListRetentionProjects`, outside a transaction |
| `Delete` | `store.DeleteRetainedRuns`: the rule is applied by the statement that locks the runs |
| `Trigger` | a trigger with the same key: `store.GetRunByIdempotencyKey`, else a new run |
| `SweepEngine` | `store.SweepReadyEvents` |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/retention
everystate Retention.tla                                       # exit 0
everystate -config RetentionBroken.cfg Retention.tla           # exit 12, OneRunPerKeyWindow
everystate -config RetentionBrokenNoRecheck.cfg Retention.tla  # exit 12, OnlyFinishedRunsDeleted
everystate -config RetentionBrokenReplayInPlace.cfg Retention.tla # exit 13, RunMovesLegal
```

The broken configurations remove one guard each:

- `RetentionBroken.cfg` drops the key window floor. A project that keeps runs for less than the
  window deletes the run, and the same key starts it again.
- `RetentionBrokenNoRecheck.cfg` deletes the runs it chose earlier without looking again, with the
  in-place replay switched on. A replay queues the run in between, and the delete removes a queued
  run. With the code's replay (a new run) no move leaves a final state, so the recheck is defence
  in depth and the main configuration passes without it.
- `RetentionBrokenReplayInPlace.cfg` switches the in-place replay on and checks `RunMovesLegal`:
  `dead_letter` to `queued` is not an edge of `runMoves`.

## Bounds and limits

One key, one run and six ticks of time, with a key window of two ticks and an engine window of
three. Child rows, the batch size and the analytics export check are outside the model. A job's
payload deduplication and rate limit windows are floors of the same shape as the key window and are
not modelled separately.

## Run moves

`RunMovesLegal` checks every step of the run state against the move table of `internal/domain`, taken from [RunFSM](../common/README.md). `run` takes `queued` as it is and `final` for any final state; `gone` is the delete, taken only from `final`.
