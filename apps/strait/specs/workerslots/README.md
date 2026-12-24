# Worker slots

The slots of one worker in a process that dispatches to its workers itself (the `all` mode), over reconnects.
The registry of the process holds the only count. A call that came over an earlier stream can be ended by its
dispatch, by the settlement of the registration and by its answer, in any order, and the slot has to come back
once. [gatewayslots](../gatewayslots/README.md) is the same for a worker whose calls come from engines in other
processes.

## Promises

1. Each call takes one slot and gives it back once: the free slots, the carried ones and those of the calls of
   this stream are always the worker's total (`SlotsConserved`).
2. The free slots are never below zero nor over the total (`SlotsInRange`).
3. A worker gets no call while its slots are taken (`NoCallWhileFull`). A call it was told to stop on its stream
   takes none, as far as the server goes.
4. Once all calls have ended, every slot is free again (`AllSlotsComeBack`).
5. A worker that changes its total with `credits` gets no call while it has as many as the new total, or more
   (`NoCallOverTotal`). Its free slots may then be below zero.

## What each action stands for

| Action | Code, `internal/workers` |
|---|---|
| `Reserve` | `reserveStream`, which takes the slot |
| `Queue` | `WorkerDispatch`: the row, then the send channel of the stream the slot is from |
| `NotSent` | `WorkerDispatch` returns before the call is queued, or takes it back in a drain: `giveBack` |
| `Superseded`, `GraceEnds` | the stream is over and did not send the call, or sent it and in `lostStreamGrace` the worker neither answered nor came back with it (`runsCall`): `requeueSupersededTask`. No slot comes back, it went with the stream |
| `TakeAnswer` | an answer in the result channel: `giveBack` |
| `StopWaiting`, `CloseTask`, `SendCancel`, `EndDispatch` | the end of the context: `DeregisterAssignment`, `closeUnansweredTask`, `sendCancel` to `currentStream`, `giveBack` |
| `Deliver` | the send loop of the stream, with `claim` of `streamHandoff` |
| `StoreAnswer` | `SendAfterHandoff` for the dispatch that waits, else `storeTaskResult` without one |
| `CreditLate` | `answered` of the registry for an answer that no dispatch took. It goes by the name of the worker, so it may meet a newer stream |
| `StreamEnds` | `cleanupRegistration`: `finalizeDisconnect` closes the rows and `AbortWorker` ends the dispatches |
| `StreamLost` | `releaseLostStream`, which leaves the rows open |
| `Connect` | `Register`, with the calls the worker names as running in `reported` and its taken slots in `carried` |
| `Reconcile` | `reconcileInFlightTasks`: the answers the registration reports |
| `Settle`, `Drop` | `settleEarlierTasks`, then `stopClosedCalls` with `dropCarried` for each call that is closed. When the statement fails the stream goes on and no call is stopped (`SettleFails`) |
| `StartLoops` | `runWorkerStreamLoops` |
| `SetCredits` | `setCredits` of the registry, for a `credits` message of the stream that is registered |
| `Finish`, `Break` | the worker, and its connection |

`EndCarried` of the model is `endCarriedLocked`, `Answered` is `answeredLocked` and `Unnamed` is
`unnamedLocked`.

## Configurations

| Configuration | What it is | Result |
|---|---|---|
| `WorkerSlots.cfg` | two slots, one reconnect | holds, 959,329 distinct states |
| `WorkerSlotsReconnects.cfg` | one slot, two reconnects | holds, 851,004 distinct states |
| `WorkerSlotsUnsettled.cfg` | two slots, one reconnect whose settlement may fail. Without promise 3, see the limits | holds, 1,121,923 distinct states |
| `WorkerSlotsCredits.cfg` | two slots, one reconnect and two `credits` messages with a total of 0, 1 or 3. Promise 5 instead of 3, see the limits | holds, 5,449,747 distinct states |
| `WorkerSlotsBroken.cfg` | a dispatch gives its slot to whatever stream the worker has, and a closed call to the first that asks | breaks `SlotsConserved`: the slot of an old stream is added to the new one, which a call of the new one holds |
| `WorkerSlotsBrokenUnsent.cfg` | a dispatch does not ask whether its call was ever sent | breaks `SlotsConserved` in the same way, for a call the worker never had |
| `WorkerSlotsBrokenNeverBack.cfg` | an answer that no dispatch waits for gives no slot back | breaks `AllSlotsComeBack`: the call was closed while the worker was away and the settlement failed, so it answers on its new stream, and the slot stays taken until it connects again |
| `WorkerSlotsBrokenSurplus.cfg` | a call that is closed frees a carried slot also when the worker names more calls than it has slots taken | breaks `NoCallWhileFull`, below |
| `WorkerSlotsBrokenCredits.cfg` | a new total makes all of its slots free | breaks `SlotsConserved`: a call that runs holds no slot any more |
| `WorkerSlotsBrokenUnnamed.cfg` | the worker counts the slot of a call it is still stopping and does not name the call | breaks `NoCallWhileFull`: the slot comes back with the dispatch of that call. The [protocol](../../../docs/reference/worker-protocol.mdx) has a registration name every call the worker still has |

The surplus: a worker with one slot runs A. A times out, so its slot goes to B, and the worker gets B with the
cancel of A. The handler of A takes a moment to stop. The worker connects again and names both, with one slot
taken. A is closed. Its slot is the one that B has by now, so the end of A frees none.

## Bounds and limits

Three calls of one worker, with one or two slots.

- Promise 3 does not hold for a registration whose settlement fails. The cancel of a call was lost with the stream,
  its dispatch gives the slot back on the new one, and nobody tells the worker again, so it gets one call too many
  until that one ends.
- Promise 3 does not hold for a worker that lowers its total: a call that was queued before the server read the
  message still reaches it.
- Three reconnects with one slot (1,332,091 states) and two with two slots (2,980,845 states) were
  checked once by hand, without a call that stops slowly.
- The worker counts right: it says that the calls it has take their slots, at most all of them.
- Rows that fail to be written and the order of several statements of one settlement are left out. Whether a
  worker is told about a closed call is [stoppedcalls](../stoppedcalls/README.md).
- The slots that a heartbeat says are held (`heartbeatSlots`) are not in the model. They are kept beside the counts
  and only take away from what a worker is offered. They are free again with the first heartbeat after the code
  has stopped.
- A drain and a revoked key end a stream like any other.

## A recorded run

A unit test can write the registry's counts after each step as JSON lines, and the checker says whether the run
is one of the model:

```sh
everystate conform -hidden 3 -limit 3000000 -config WorkerSlots.cfg -trace run.jsonl WorkerSlots.tla
```

## Run

```sh
cd apps/strait/specs/workerslots
everystate WorkerSlots.tla                                          # exit 0
everystate -config WorkerSlotsBroken.cfg WorkerSlots.tla            # exit 12, SlotsConserved
everystate -config WorkerSlotsBrokenSurplus.cfg WorkerSlots.tla     # exit 13, NoCallWhileFull
```
