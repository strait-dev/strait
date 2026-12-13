# Log drain cursor model

`LogDrain.tla` models one log drain: the outbox relay appending a feed row for each finished run,
and drain workers on several nodes that lease the drain's cursor, send the rows past it and move
it. A run is a feed row, named by its `seq`.

```sh
cd apps/strait
everystate -workers auto -config specs/logdrain/LogDrain.cfg specs/logdrain/LogDrain.tla
```

## Promises

| Property | Meaning |
|---|---|
| `NoRowSkipped`, `NoRowLost` | the cursor passes a row only after the endpoint accepted it or it was given up on, across crashes, expired leases and failed sends |
| `CursorNeverGoesBack` | a node that lost its lease writes nothing |
| `RepeatsAreDroppable` | a batch sent again is the same batch, so it carries the same dedupe token |
| `OnlyRefusedOrOutlastedRunsDie` | only a run the endpoint refuses, or one whose sends kept failing past `GiveUpAfter`, is given up on |
| `GivenUpAreRecorded` | the cursor passes a run the endpoint did not accept only after a `log_drain.runs_dropped` entry names it |
| `EveryRunReachesTheDrain` | every finished run is accepted or given up on in the end |

## Configurations

| File | Mutation | Result |
|---|---|---|
| `LogDrain.cfg` | the design | holds, 2,062 distinct states |
| `LogDrainBroken.cfg` | relay passes insert into the feed without the fence | a lower `seq` commits after the cursor passed it and is never sent |
| `LogDrainBrokenMoveFirst.cfg` | the cursor moves when the batch is claimed | a crash loses the batch |
| `LogDrainBrokenUnfenced.cfg` | the cursor is written without checking the lease | a stale node moves the cursor back |
| `LogDrainBrokenUnpinned.cfg` | the batch's upper bound is not stored | a retry sends a larger batch with a new token |
| `LogDrainBrokenUnrecorded.cfg` | the cursor passes a given-up run before its audit entry | a run is lost with nothing the project can see |
| `LogDrainFindingOutageGivesUpRuns.cfg` | the code: a lone run whose sends keep failing is given up on | `OnlyRefusedRunsDie` fails: a long outage that answers 500 loses runs, which the audit entry and `strait_log_drain_runs_given_up_total` report |

The first mutation is why the feed has its own `seq`, written only by the fenced relay pass: an
outbox `seq` is taken by producers before they commit, so a cursor over it would skip rows.

## Bounds

3 runs, 2 nodes, run 3 refused, 2 faults (crashes, expired leases, failed sends), a lone run given up on after 2 failed sends in a row (`failuresBeforeSplit` is 20 in the code). Safety and
liveness were also run once with runs 1 and 2 refused, and with 4 runs and 3 faults.

## What each action stands for

| Action | Code |
|---|---|
| `Insert`, `Commit` | `CreateOutboxLogDrainRuns` inside the relay pass, `internal/events`, under `HoldOutboxFence` |
| `Claim` | `ClaimLogDrains`, then `PinLogDrainBatch` when the batch is cut to fit, `internal/store/log_drain_cursors.go` |
| `Send` | `Worker.deliver`, `internal/logdrain/worker.go`; `Service.DrainRunEvents` |
| `Audit` | `Worker.recordDead`, `RecordLogDrainDead`, `internal/store/log_drain_cursors.go`: the `log_drain.runs_dropped` entry, written before the cursor passes a run given up on. It does not hold the lease, so a node that lost it can write the entry again |
| `Record` | `Worker.settle`: `AdvanceLogDrain` to move or give up, `DeferLogDrain` to retry or halve, both conditional on the lease token |
| `Crash`, `Expire` | the process dies, or the lease passes `lease_until` |

## Left out

Which drains a claim reads is [logdrainpending](../logdrainpending/README.md). More than one
drain (their cursors share nothing but the feed); the removal of feed rows every
drain has passed, and of rows older than the retention; a run deleted before it was sent; the
`failures` reset to 17 instead of 0 after a good half of a split; a repeat entry in the audit record, which a set cannot show; disabled drains.
