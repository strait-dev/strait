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

### Pause and stop

`LogDrainFixed.cfg` adds a global pause and a drain that stops after it failed for long, 7 days in the
plan. The code does not have them yet.

| Property | Meaning |
|---|---|
| `NothingClaimedWhilePaused` | no batch is claimed during the pause; one claimed just before can still leave |
| `UnsentRowsAreKept` | a run the drain has not passed leaves the feed only once the drain has stopped, so a pause loses none |
| `StopIsTold` | a stopped drain has its audit entry: the entry and the stop are one transaction that checks the lease |
| `StopsOnlyAfterFailing` | the time of a pause does not count as time of failing |
| `EveryRunReachesTheDrainOrItStops` | every run is accepted or given up on, unless the drain stopped |

Three rules for the code follow:

- **The sweep by age may not look at age alone.** `SweepLogDrainFeed` removes every row older than 7 days.
  A pause of 7 days would lose runs, and so would stopping the sweep during the pause only, since the rows are
  too old the moment it ends. An unsent row goes by age only after its drain stopped. This also
  covers a drain that fails: its oldest row is older than its first failure, so with 7 days for both the row
  would go before the project is told.
- **The sweep takes a batch whose end is fixed as a whole.** The endpoint may have accepted it without the node
  knowing. After the drain is turned on again, what is left of it would carry another dedupe token.
- **Time of failing is counted without the pause**, or starts again when the pause ends.

## Configurations

| File | Mutation | Result |
|---|---|---|
| `LogDrain.cfg` | the design | holds, 3,117 distinct states |
| `LogDrainBroken.cfg` | relay passes insert into the feed without the fence | a lower `seq` commits after the cursor passed it and is never sent |
| `LogDrainBrokenMoveFirst.cfg` | the cursor moves when the batch is claimed | a crash loses the batch |
| `LogDrainBrokenUnfenced.cfg` | the cursor is written without checking the lease | a stale node moves the cursor back |
| `LogDrainBrokenUnpinned.cfg` | the batch's upper bound is not stored | a retry sends a larger batch with a new token |
| `LogDrainBrokenUnrecorded.cfg` | the cursor passes a given-up run before its audit entry | a run is lost with nothing the project can see |
| `LogDrainFixed.cfg` | the design with pause and stop, run 2 refused | holds, 323,574 states |
| `LogDrainFixedRepeats.cfg` | the same with no refused run and 4 faults | holds, 452,898 states |
| `LogDrainBrokenStopFirst.cfg` | the drain stops before its audit entry | a stopped drain that told nobody |
| `LogDrainBrokenPauseSweep.cfg` | the sweep looks at age alone, as the code does | unsent runs are removed |
| `LogDrainBrokenPauseCounts.cfg` | the pause counts as failing | a drain stops too early |
| `LogDrainBrokenPauseIgnored.cfg` | the claim does not look at the pause | a batch is claimed while paused |
| `LogDrainBrokenSweepCuts.cfg` | the sweep removes one row of a batch whose end is fixed | the rest is sent with another token |
| `LogDrainFindingOutageGivesUpRuns.cfg` | the code: a lone run whose sends keep failing is given up on | `OnlyRefusedRunsDie` fails: a long outage that answers 500 loses runs, which the audit entry and `strait_log_drain_runs_given_up_total` report |

The first mutation is why the feed has its own `seq`, written only by the fenced relay pass: an
outbox `seq` is taken by producers before they commit, so a cursor over it would skip rows.

## Bounds

3 runs, 2 nodes, run 3 refused, 2 faults (crashes, expired leases, failed sends), a lone run given up on after 2 failed sends in a row (`failuresBeforeSplit` is 20 in the code). Safety and
liveness were also run once with runs 1 and 2 refused, and with 4 runs and 3 faults. With pause and stop:
2 runs, 3 or 4 faults, 4 ticks of time, rows kept for 2 ticks, a stop after 2 ticks of failing, one pause, and the
drain turned on again once.

## What each action stands for

| Action | Code |
|---|---|
| `Insert`, `Commit` | `CreateOutboxLogDrainRuns` inside the relay pass, `internal/events`, under `HoldOutboxFence` |
| `Claim` | `ClaimLogDrains`, then `PinLogDrainBatch` when the batch is cut to fit, `internal/store/log_drain_cursors.go` |
| `Send` | `Worker.deliver`, `internal/logdrain/worker.go`; `Service.DrainRunEvents` |
| `Audit` | `Worker.recordDead`, `RecordLogDrainDead`, `internal/store/log_drain_cursors.go`: the `log_drain.runs_dropped` entry, written before the cursor passes a run given up on. It does not hold the lease, so a node that lost it can write the entry again |
| `Record` | `Worker.settle`: `AdvanceLogDrain` to move or give up, `DeferLogDrain` to retry or halve, both conditional on the lease token |
| `Crash`, `Expire` | the process dies, or the lease passes `lease_until` |
| `Sweep` | the rows past the retention in `SweepLogDrainFeed`, `internal/store/log_drain_cursors.go`, which today looks at age alone |
| `TurnOn` | `UpdateLogDrain` with `enabled` |
| `Pause`, `Lift`, `StopDrain` | not in the code yet |
| `Tick` | time passes |

`TellLater` is only used by a mutation.

## Left out

Which drains a claim reads is [logdrainpending](../logdrainpending/README.md). More than one
drain (their cursors share nothing but the feed); the removal of feed rows every
drain has passed; a drain that answers well but falls behind by more than the retention, which never fails
and so never stops; a run deleted before it was sent; the
`failures` reset to 17 instead of 0 after a good half of a split; a repeat entry in the audit record, which a set cannot show; disabled drains.
