# One event and the waits on its key

## Promise

An event ends every open wait on its key that may take it, also a wait that opens while the event is sent, and
also after a kill at any point. Each wait ends once, by an event, its timeout or a cancel. A run takes an event
for one of its waits only, and only for a step that still waits: the wait of a step that an operator skipped or
completed takes nothing.

## What each action stands for

| Action | Code |
|---|---|
| `Send` | `store.SendKeyEvent`: the event and its `event_delivery` timer in one statement, with no lock |
| `TakeKey`, `Insert`, `CommitOpen`, `AbortOpen` | `store.CreateEventTrigger`: the shared lock on the key, then one statement that inserts the wait and looks for a stored event, then the end of the caller's transaction. A wait that saw an event commits with an `event_match` timer. |
| `ReadBlock` | `store.NextWaitsOfEvents`: the barrier (`store.passEventKeys`) before the first block, then the next waits past the cursor, in the order of their ids. A block has any size here and up to 500 waits in the code. The last one delivers the event. |
| `CommitBlock` | `TimerDriver.matchEvents` and the commit of its batch: the runs are locked, the waits and events are read again, one wait of each run ends and the cursor moves. After a failure `TimerDriver.wakesOf` ends no wait and gives each its own `event_match` timer (`store.ArmEventMatches`), so a run that cannot move holds back only its own wait. |
| `KillDelivery` | the leader dies before that commit, or the transaction fails and the timer counts it. The same timer is taken again. |
| `FireMatch`, `TimeOut` | the `event_match` and `event_timeout` timers of a wait; a timeout takes a stored event first |
| `Cancel` | the cancel of a wait or of its run, which locks the run first. A job run that got its event cancels its other waits the same way. |
| `EndByHand` | `StepCallback.SkipStep` and `ForceCompleteStep`, which close the wait with `store.CancelStepWaitsScoped`, and the skip of the steps after a failed one (`store.SkipStepRunsByRefs`) |

The locks are in [wait-lock-order](../wait-lock-order/README.md) and [lockorder](../lockorder/README.md).

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/event-wait
everystate EventWait.tla                                          # exit 0
everystate -config EventWaitBroken.cfg EventWait.tla              # exit 12, NothingMissed
everystate -config EventWaitBrokenRecheck.cfg EventWait.tla       # exit 12, OneWinner
everystate -config EventWaitBrokenCursor.cfg EventWait.tla        # exit 12, NothingMissed
everystate -config EventWaitBrokenHand.cfg EventWait.tla          # exit 12, LiveWaitTakesIt
```

| Constant | Without the guard | Configuration |
|---|---|---|
| `Barrier` | a wait whose insert did not see the event commits after the delivery read the open waits, and nobody looks at it again | `EventWaitBroken.cfg` |
| `Recheck` | a delivery ends a wait that a timeout or a cancel ended after it was read | `EventWaitBrokenRecheck.cfg` |
| `OneCommit` | the leader dies after the cursor moved past a wait and before the wait ended | `EventWaitBrokenCursor.cfg` |
| `HandCloses` | a step ends by hand and its wait stays open, so it takes the event from the wait of another step | `EventWaitBrokenHand.cfg` |

## Checked against the code

`TestConform_EventWait` (`internal/pipelines/event_wait_conform_integration_test.go`) records the real code on
PostgreSQL and has the checker say whether the model allows it, as
[tracelog](../../internal/testutil/tracelog/README.md) describes:

- a wait whose transaction is open while the event is sent and delivered;
- a wait opened after the delivery, once by a transaction that dies and once by one that commits;
- an operator who skips the step of a wait between the read and the commit of a delivery;
- a delivery killed before its commit, and one that a run refuses;
- a timeout that takes the stored event, and one that finds it used.

A recording where the delivery missed the new wait, and one where the skipped step took the event, must be
refused.

## Bounds and limits

One event, two waits of one pipeline run and one of a job run, one aborted open and one killed delivery. Filters,
environments and the choice among several events are left to the integration tests of `internal/pipelines`.
