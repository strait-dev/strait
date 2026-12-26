# Job stats rollup model

`JobStats.tla` models how finished runs reach `run_stats`: a run that reaches a final state
commits one outbox event, and the relay pass that publishes the event adds the run to the rollup
in the same transaction. Passes roll back, and a successor takes the relay over.

```sh
cd apps/strait
everystate -config specs/job-stats/JobStats.cfg specs/job-stats/JobStats.tla
```

## Promise

The rollup counts every finished run exactly once. The upsert adds to what a row holds, so it is
not safe to repeat: the transaction is what makes it happen once.

## What each action stands for

| Action | Code |
|---|---|
| `Finish` | the statement that moves a run to a final state, or inserts it in one, and writes its event: `runMovedOutboxEffect` (`internal/store/run_sql.go`) and `runCreatedOutboxEffect` (`internal/store/run_intake.go`) |
| `TakeFence` | `OutboxListener.TakeFence` |
| `List` | `Relay.publishBatch`: `HoldOutboxFence`, then `ListPendingOutboxEvents` |
| `Commit` | `Relay.deliver`: `FoldJobRunStats`, then `MarkOutboxEvents`, committed together. When the fold fails, its note in `event_sink_owed` commits instead, and `Relay.retrySink` later commits the fold with the end of the note |
| `Abort` | the pass's transaction rolling back: a crash, a lost session or a failed statement |
| `FoldAlone` | not in the code: the fold as a write of its own, for `JobStatsBroken.cfg` |

## Configurations

| File | Model | Checks | Result today |
|---|---|---|---|
| `JobStats.cfg` | the code | `TypeOK`, `CountedAtMostOnce`, `PublishedIsCounted`, `EveryFinishCounted` | holds, 2,288 distinct states |
| `JobStatsBroken.cfg` | the fold commits apart from the mark | `CountedAtMostOnce` | violated: a rollback after the fold counts the batch again |
| `JobStatsBrokenUnfenced.cfg` | passes that do not hold the fence | `CountedAtMostOnce` | violated: a replaced relay and its successor fold the same events |

Bounds: three runs, two relays, three fence changes, two rolled back passes.

## Left out

- A fold that fails and is done later. A savepoint that rolls back takes its fold with it, and `WrittenOnce` in
  [sinkowed](../sinkowed/README.md) covers the retry.
- An event the relay gives up on after its last attempt. Its run is never counted.
- Buckets, histogram bins and pruning of old rows, which unit and integration tests cover.
