# Run retention

## Promise

Retention never deletes an unfinished run, a trigger that repeats an idempotency key inside its
window never starts a second run, and an unfinished run keeps the row that deduplicates its ready
event.

## What each action stands for

| Action | Code |
|---|---|
| `Finish` | a run reaches a final state and gets `finished_at` |
| `Replay` | a dead-letter replay in place, which emits a new ready event |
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
```

The broken configurations remove one guard each:

- `RetentionBroken.cfg` drops the key window floor. A project that keeps runs for less than the
  window deletes the run, and the same key starts it again.
- `RetentionBrokenNoRecheck.cfg` deletes the runs it chose earlier without looking again. A replay
  queues the run in between, and the delete removes a queued run.

## Bounds and limits

One key, one run and six ticks of time, with a key window of two ticks and an engine window of
three. Child rows, the batch size and the analytics export check are outside the model. A job's
payload deduplication and rate limit windows are floors of the same shape as the key window and are
not modelled separately.
