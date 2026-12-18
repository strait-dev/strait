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

### Pause, stop and age

`LogDrainFixed.cfg` adds a global pause, a drain that stops after it failed for 7 days, and the age of the
feed. The code has the stop and the age. The pause of the claim is not in it yet; the rules that keep a pause
from costing a run are.

| Property | Meaning |
|---|---|
| `NothingClaimedWhilePaused` | no batch is claimed during the pause; one claimed just before can still leave |
| `UnsentRowsAreKept` | a run a drain has not passed leaves the feed only once the drain is off |
| `DroppedOnlyAfterItsChance` | a working drain that is too far behind drops a run only when it could have been sent for the whole retention: a pause or a failing endpoint uses none of that time |
| `GivenUpAreRecorded` | such a drop has its `log_drain.runs_dropped` entry, in the transaction that moves the cursor |
| `StopIsTold` | a stopped drain has its audit entry: the entry and the stop are one transaction that checks the lease |
| `StopsOnlyAfterFailing` | the time of a pause does not count as time of failing |
| `EveryRunReachesTheDrainOrItStops` | every run is accepted or given up on, unless the drain stopped |

Four rules of the code follow:

- **No row goes by age alone.** A row that a drain still needs stays. A drain that is off passes its old rows in
  the sweep. A drain that works passes them itself, with an audit entry. A drain that fails keeps them until it
  stops, since its oldest row is older than its first failure and would go before the project is told.
- **A batch whose end is fixed goes as a whole.** The endpoint may have accepted it without the node knowing.
  What is left of it would carry another dedupe token.
- **The claim decides that a batch is too old**, so nothing that happens after it, such as a pause, counts
  against its runs.
- **Time a batch waits for Strait is not the endpoint's.** The claim moves the start of the failing time
  forward by the wait, and starts the working time again after a wait of over a minute. This covers a pause and
  a time with no worker, without reading either. A pause of a failing drain that has nothing to send, or that is
  in a backoff (5 minutes at most), still counts as failing.

## Configurations

| File | Mutation | Result |
|---|---|---|
| `LogDrain.cfg` | the design | holds, 3,117 distinct states |
| `LogDrainBroken.cfg` | relay passes insert into the feed without the fence | a lower `seq` commits after the cursor passed it and is never sent |
| `LogDrainBrokenMoveFirst.cfg` | the cursor moves when the batch is claimed | a crash loses the batch |
| `LogDrainBrokenUnfenced.cfg` | the cursor is written without checking the lease | a stale node moves the cursor back |
| `LogDrainBrokenUnpinned.cfg` | the batch's upper bound is not stored | a retry sends a larger batch with a new token |
| `LogDrainBrokenUnrecorded.cfg` | the cursor passes a given-up run before its audit entry | a run is lost with nothing the project can see |
| `LogDrainFixed.cfg` | the design with pause, stop and age, run 2 refused | holds, 1,061,599 states |
| `LogDrainFixedRepeats.cfg` | the same with no refused run and 4 faults | holds, 1,267,178 states |
| `LogDrainFixedGivesUp.cfg` | the same when a lone run is given up on after one failed send | holds, 946,020 states |
| `LogDrainFixedLive.cfg` | the design with 2 faults and 3 ticks, and its liveness, which takes most of the time | holds, 191,158 states |
| `LogDrainBrokenStopFirst.cfg` | the drain stops before its audit entry | a stopped drain that told nobody |
| `LogDrainBrokenPauseSweep.cfg` | the sweep looks at age alone | unsent runs are removed |
| `LogDrainBrokenDropUntold.cfg` | a working drain drops its old runs without an audit entry | runs are lost without a word |
| `LogDrainBrokenDropAfterPause.cfg` | the pause counts as time the drain worked | old runs are dropped when the pause ends |
| `LogDrainBrokenPauseCounts.cfg` | the pause counts as failing | a drain stops too early |
| `LogDrainBrokenPauseIgnored.cfg` | the claim does not look at the pause | a batch is claimed while paused |
| `LogDrainBrokenSweepCuts.cfg` | the sweep removes one row of a batch whose end is fixed | the rest is sent with another token |
| `LogDrainFindingOutageGivesUpRuns.cfg` | the code: a lone run whose sends keep failing is given up on | `OnlyRefusedRunsDie` fails: a long outage that answers 500 loses runs, which the audit entry and `strait_log_drain_runs_given_up_total` report |

The first mutation is why the feed has its own `seq`, written only by the fenced relay pass: an
outbox `seq` is taken by producers before they commit, so a cursor over it would skip rows.

`LogDrainFixedGivesUp.cfg` leaves `RepeatsAreDroppable` out. A node that lost its lease can have its batch accepted
after another node split that batch, so an endpoint that fails for an hour and then works may get a run twice
under two tokens. The `id` of each event is then what drops the repeat.

## Bounds

3 runs, 2 nodes, run 3 refused, 2 faults (crashes, expired leases, failed sends), a lone run given up on after 2 failed sends in a row (`failuresBeforeSplit` is 20 in the code). Safety and
liveness were also run once with runs 1 and 2 refused, and with 4 runs and 3 faults. With pause and stop:
2 runs, 3 or 4 faults, 4 ticks of time, rows kept for 2 ticks, a stop after 2 ticks of failing, one pause, and the
drain turned on again once. A relay pass commits within the tick of its insert or later; a row ages from the insert.

## What each action stands for

| Action | Code |
|---|---|
| `Insert`, `Commit` | `CreateOutboxLogDrainRuns` inside the relay pass, `internal/events`, under `HoldOutboxFence` |
| `Claim` | `ClaimLogDrains`, then `PinLogDrainBatch` when the batch is cut to fit, `internal/store/log_drain_cursors.go` |
| `Send` | `Worker.deliver`, `internal/logdrain/worker.go`; `Service.DrainRunEvents` |
| `Audit` | `Worker.recordDead`, `RecordLogDrainDead`, `internal/store/log_drain_cursors.go`: the `log_drain.runs_dropped` entry, written before the cursor passes a run given up on. It does not hold the lease, so a node that lost it can write the entry again |
| `Record` | `Worker.settle`: `AdvanceLogDrain` to move or give up, `DeferLogDrain` to retry or halve, both conditional on the lease token. `failing` and `works` are `failing_since` and `working_since` |
| `Crash`, `Expire` | the process dies, or the lease passes `lease_until` |
| `Overdue`, `Drop` | `ClaimLogDrains` decides it, `DropOverdueLogDrainRuns` does it. The code also passes the old rows after the batch, which stands for repeated claims and drops |
| `StopDrain` | `StopLogDrain` |
| `Sweep` | `SweepLogDrainFeed`: the cursor of a drain that is off passes its old rows, and the rows every drain passed leave the feed |
| `TurnOn` | `UpdateLogDrain` with `enabled` |
| `Pause` | not in the code yet: the claim has to read it |
| `Lift` | the first claim after it, which finds that the batch waited |
| `Tick` | time passes |

`TellLater` is only used by a mutation.

## Left out

Which drains a claim reads is [logdrainpending](../logdrainpending/README.md). More than one
drain (their cursors share nothing but the feed); the removal of feed rows every
drain has passed; a run deleted before it was sent; a `401` or another answer that refuses every batch, which counts as failing and is given up on at once; the
`failures` reset to 17 instead of 0 after a good half of a split; a repeat entry in the audit record, which a set cannot show; a drain that a person turned off, which the sweep treats like a stopped one.
