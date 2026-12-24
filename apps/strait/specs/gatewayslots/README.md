# Gateway slots

The slots of one worker whose stream ends in a gateway, while engines in other processes send it calls. The
registry of the gateway decides what the worker gets. Engines choose a worker by its row: its slots, less its
open tasks, less `slots_carried`, the slots of calls that came over an earlier stream and that no open task
accounts for. [workerslots](../workerslots/README.md) is the same for a process that dispatches to its workers
itself, and [gatewayroute](../gatewayroute/README.md) says who may claim a task and what becomes of its run.

## Promises

1. Each call takes one slot of the stream and gives it back once: the free slots, the carried ones and the
   tasks of the stream are always the worker's total (`SlotsConserved`).
2. The free slots, and `slots_carried` in the row, are never below zero nor over the total (`SlotsInRange`).
3. A worker gets no call while its slots are taken, whatever old reading an engine chose it by
   (`NoCallWhileFull`).
4. Once all calls have ended, every slot is free again at the gateway (`AllSlotsComeBack`), and engines read so
   in the row, also when a flush crossed a take-over (`EnginesSeeThemAll`).

## What each action stands for

| Action | Code, `internal/workers` unless said |
|---|---|
| `Offer` | `Sender`: the choice from `LiveWorkers`, which may be old, then `CreateWorkerTasks` |
| `TakeBack` | `WithdrawWorkerTask`, `CloseLostWorkerTask` |
| `Cancel` | `CancelWorkerTask`, which addresses the cancel to the gateway in the worker's row |
| `Claim`, `HandOver` | `ClaimGatewayTasks`, then `deliver` of the registry or `DeclineGatewayTasks`, all under `claiming` |
| `PassCancel` | `passOnCancelPage`, under `claiming`: `cancel` of the registry, then `FinishGatewayCancels` |
| `Send` | the send loop of the stream |
| `StoreAnswer`, `CreditAnswer` | `takeGatewayAnswer`: `storeGatewayResult`, then `answered` of the registry. It goes by the name of the worker, so it may meet a newer stream |
| `Ends` | `cleanupRegistration` or `releaseLostStream`: `endDelivery`, then `EndWorkerStream` |
| `Connect` | `Register`, which declines what the replaced stream never sent |
| `WriteRow` | `RegisterWorker` |
| `TakeOver`, `Record` | `settleEarlierTasks`: the statement of `TakeOverWorkerTasks`, then `tookOver` of the registry |
| `Drop` | `stopClosedCalls` with `dropCarried` |
| `StartLoops` | `runWorkerStreamLoops` |
| `FlushRead`, `FlushWrite` | `workerLiveness.flush`: the snapshot, then `FlushWorkerLiveness`, which leaves the row of a newer registration alone |
| `Finish`, `Break` | the worker, and its connection |

## Configurations

| Configuration | What it is | Result |
|---|---|---|
| `GatewaySlots.cfg` | three calls, two gateways, two slots, one reconnect | holds, 2,501,069 distinct states |
| `GatewaySlotsOneSlot.cfg` | the same with one slot and calls that stop slowly | holds, 969,507 distinct states |
| `GatewaySlotsReconnects.cfg` | two calls, one slot, two reconnects, calls that stop slowly | holds, 2,296,400 distinct states |
| `GatewaySlotsLive.cfg` | two calls and a flush that runs again and again | holds, 281,708 distinct states |
| `GatewaySlotsBroken.cfg` | the flush does not write `slots_carried` | breaks `EnginesSeeThemAll`: the slot of a call that was closed while the worker came back stays taken in the row |
| `GatewaySlotsBrokenLateAnswer.cfg` | the gateway does not know which calls hold the carried slots | breaks `SlotsConserved`, below |
| `GatewaySlotsBrokenCancel.cfg` | a pass over the cancels does not hold `claiming` | breaks `SlotsConserved`, below |

The late answer: a worker runs A and B. The answer of A is read on the old stream and takes long to store. The
worker connects again and names B. The old handler ends and gives back the slot of A by the name of the worker, and
the new stream takes that for the end of B. The worker gets one call too many.

The cancel: the statement of the take-over says that A is open. Its engine cancels it, and the gateway passes
the cancel on and gives the slot back. Then the take-over is recorded, and A is a task of the stream again that
nobody will end.

## Bounds and limits

- Two slots with calls that stop slowly were checked once by hand for three calls and one reconnect
  (4,973,950 states) and for two calls and two reconnects (7,580,751 states).
- The worker counts right and names every call it still has, as in workerslots.
- The slots that a heartbeat says are held (`heartbeatSlots`) are not in the model. They are kept beside the counts
  and only take away from what a worker is offered, so promises 1 to 3 do not depend on them. `slots_carried` in
  the row includes them, and promise 4 needs a heartbeat of the worker after its code has stopped.
- The total is fixed. What `credits` do to the counts of a stream is in workerslots. An engine that reads the old total
  in the row offers a call that the gateway declines.
- A gateway that dies, a lease that ends and a lost notification are in gatewayroute. A drain is in
  [gatewaydrain](../gatewaydrain/README.md).
- Between a flush and a take-over that cross, the row may say for one flush interval that a call takes two
  slots. An engine then offers one call less, never one more than the gateway takes.
- How many calls the engines offer is not bounded by the model. The gateway declines what finds no slot.

## Run

```sh
cd apps/strait/specs/gatewayslots
everystate GatewaySlots.tla                                            # exit 0
everystate -config GatewaySlotsBroken.cfg GatewaySlots.tla             # exit 13, EnginesSeeThemAll
everystate -config GatewaySlotsBrokenLateAnswer.cfg GatewaySlots.tla   # exit 12, SlotsConserved
```
