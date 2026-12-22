# Gateway route

## Promise

An engine sends a run to a worker whose stream ends in another process, a gateway. They share only
the database: the engine writes a `worker_tasks` row addressed to the gateway, the gateway claims the
row, sends the task and writes the answer back to the row. A notification is a hint that may be lost,
the worker may lose its stream and connect to the other gateway, and any process may be killed.

1. A worker gets a task at most once, and at most one task of an attempt (`SentOnce`).
2. A run has at most one open task (`OneOpenTask`).
3. A task the engine offers to another worker was never sent and never will be
   (`TakenBackIsNeverSent`).
4. A result ends the run at most once (`ResultAppliedOnce`), and only a result of the current attempt
   does (`ResultIsOfTheAttempt`).
5. The engine never waits for ever, and no run stays `running` with nobody on it (`EveryAttemptEnds`).
6. A cancel reaches the gateway it is addressed to, unless that gateway died (`CancelIsTold`).
7. A task does not stay open for ever once its run is past it, so it gives the worker's slot back
   (`SlotIsFreed`).
8. An engine spends an attempt only once a worker may have got its call (`OnlyASentCallIsSpent`).
9. Every move of the run is in the move table (`RunMovesLegal`).
10. A connected worker is in service: nothing that is left of an older stream of it takes it out
    (`ConnectedIsInService`).
11. A connected worker that still has a canceled call is told to stop it, on the stream it has now
    (`CanceledCallIsStopped`).

"At most once" is for one attempt. A worker that was lost after the send may have done the work, so the
attempt ends and the job's retry policy decides. The retry carries the same idempotency key.

## What each action stands for

The engine is `Sender` in `internal/workers`, the gateway is `delivery` there, and the statements are in
`internal/store`. The rules the two sides keep are in the
[workers README](../../internal/workers/README.md#sending-a-task-to-another-process).

| Action | Code |
|---|---|
| `ClaimRun` | the executor's claim, which takes worker-mode runs of the queues in `SnapshotWorkerQueueAvailability` of `LiveWorkers` only |
| `Route` | `sendTask` of `Sender`: the choice of `LiveWorkers`, `CreateWorkerTasks`, then the notification on `GatewayChannel` |
| `NoWorker` | `ErrNoWorkerForQueue`: the executor requeues the run |
| `Unreachable` | `maxReroutes` in `Send`, which returns `ErrCallNotSent`: the executor lets the run wait and keeps its attempt |
| `Apply` | `answered` in `settle`, then the executor's move of the run, which closes the task in the same statement when it ends the run (`RunMove.Task`) and is followed by `CompleteWorkerTask` when it does not |
| `Reroute` | `declined` in `settle` |
| `Withdraw` | `settle`: `WithdrawWorkerTask` |
| `GiveUp`, `EndLost` | `lost` in `settle`: `CloseLostWorkerTask` |
| `LetGo` | `closed` in `settle` |
| `Cancel` | `stopTask`: `CancelWorkerTask` |
| `KillEngine`, `Recover` | the stale run pass of the scheduler, and `RecoverStaleWorkerTasksExceptRefs`, once the attempt has no heartbeat |
| `SweepEnded` | `RecoverStaleWorkerTasksExceptRefs` for the row of an attempt that is over |
| `LateResult` | `RecoverLateResults`: `ClaimRecoverableWorkerTaskResults`, then `FinalizeWorkerRunResult`, whose move checks the claim of the task |
| `PickTasks`, `ClaimTasks` | `ClaimGatewayTasks`: the statement reads the rows, then locks and checks each one |
| `Send` | `deliver` of the registry, which queues the claimed task on the stream |
| `DeclineClosed`, `DeclineFull` | `DeclineGatewayTasks` |
| `Notice` | `beginEnd`: the stream is over, and the write of its end waits for a liveness flush under way |
| `GiveUpStream` | `releaseLostStream`: `declineUnsent` takes what is queued on the stream and declines it, which excludes a registration of the worker and comes before the end is written |
| `WriteEnd` | `EndWorkerStream`, which closes the worker's tasks only while its row names the gateway and the registration of the stream |
| `TellCancel` | `ListGatewayCancels`, the cancel message, `FinishGatewayCancels`. In a process that holds its own streams it is the canceled call of `WorkerDispatch`, which asks `currentStream` |
| `LeaseEnds` | `workers.stream_lease_expires_at` passes |
| `Connect` | the registration of a stream: `RegisterWorker` names the gateway in the worker's row, then `TakeOverWorkerTasks` settles the tasks of earlier streams and the worker is told to stop the calls that are closed. It waits for a claim of its own gateway that is under way (`claiming`) |
| `Answer` | `RecordWorkerAnswer` |
| `Break`, `KillGateway` | a lost connection, a killed gateway |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/gatewayroute
everystate GatewayRoute.tla                                             # exit 0
everystate -config GatewayRouteBroken.cfg GatewayRoute.tla              # exit 12, SentOnce
everystate -config GatewayRouteBrokenOldAttempt.cfg GatewayRoute.tla    # exit 12, ResultIsOfTheAttempt
everystate -config GatewayRouteBrokenNoLease.cfg GatewayRoute.tla       # exit 13, EveryAttemptEnds
everystate -config GatewayRouteBrokenNoPoll.cfg GatewayRoute.tla        # exit 13, EveryAttemptEnds
everystate -config GatewayRouteBrokenNoReconcile.cfg GatewayRoute.tla   # exit 13, EveryAttemptEnds
everystate -config GatewayRouteBrokenStaleGateway.cfg GatewayRoute.tla  # exit 13, EveryAttemptEnds
everystate -config GatewayRouteBrokenNoHandover.cfg GatewayRoute.tla    # exit 13, EveryAttemptEnds
everystate -config GatewayRouteBrokenNoSweep.cfg GatewayRoute.tla       # exit 13, SlotIsFreed
everystate -config GatewayRouteBrokenSpendsUnsent.cfg GatewayRoute.tla  # exit 13, OnlyASentCallIsSpent
everystate -config GatewayRouteBrokenStaleEnd.cfg GatewayRoute.tla      # exit 12, ConnectedIsInService
everystate -config GatewayRouteBrokenForgetsUnsent.cfg GatewayRoute.tla # exit 13, OnlyASentCallIsSpent
everystate -config GatewayRouteBrokenOldStream.cfg GatewayRoute.tla     # exit 12, CanceledCallIsStopped
```

The model has 5,311,910 distinct states. Each broken configuration removes one guard:

- `GatewayRouteBroken.cfg` sends the rows a gateway reads without claiming them. Two passes send one
  task twice.
- `GatewayRouteBrokenOldAttempt.cfg` lets the sweep of late results apply an answer of an earlier
  attempt to the run.
- `GatewayRouteBrokenNoLease.cfg` waits for a task whatever happened to its worker. A dead gateway then
  holds the run for ever.
- `GatewayRouteBrokenNoPoll.cfg` claims only when notified. One lost notification holds the run.
- `GatewayRouteBrokenNoReconcile.cfg` leaves a claimed task open when the worker reconnects and does
  not report it. The lease is alive again, so nobody gives the task up.
- `GatewayRouteBrokenStaleGateway.cfg` lets a gateway claim the tasks of a worker that moved to another
  gateway. It sends them on a stream the worker has left.
- `GatewayRouteBrokenNoHandover.cfg` leaves a row open that is addressed to the gateway a worker left and
  that nobody has claimed yet. That gateway had read the row before the worker moved, claims it after, and
  the worker's reconnect has already settled its tasks.
- `GatewayRouteBrokenNoSweep.cfg` leaves the row of a dead engine whose run the reaper has moved. It
  counts as a taken slot of the worker for ever.
- `GatewayRouteBrokenSpendsUnsent.cfg` ends the attempt of a call that every worker it was offered to refused.
  Workers that are only busy then use up the attempts of a run within milliseconds.
- `GatewayRouteBrokenStaleEnd.cfg` ends a stream by the name of its gateway alone. The worker has connected to the
  same gateway again by then, and is taken out of service with the calls of its new stream.
- `GatewayRouteBrokenForgetsUnsent.cfg` gives a stream up without declining the tasks that are queued on it. They
  are closed as lost, and an attempt is spent on a call no worker got.
- `GatewayRouteBrokenOldStream.cfg` tells a worker to stop a call on the stream the call was sent on. The worker
  has connected again, and runs the canceled call to its end.

## Bounds and limits

One run of two attempts, two tasks for each attempt, two gateways, one worker that connects at most
three times, one refusal, and one kill each of a gateway and an engine.

- The code offers a call to four workers where the model has two. The count of tasks stays when a run goes
  back to the queue, which bounds the model and which the code does not do.
- Times are left out: an engine also takes back a task that no gateway claimed for a while
  (`claimPatience`), which the model allows at any moment.
- A process that holds the stream of the worker it picked hands the task over in memory and writes its
  row claimed already. That is `Route` and the claim in one step.
- How a worker is chosen, and that a worker is not given more than its slots, are left out. The
  promises hold for any choice.
- A gateway that takes a worker over cannot tell a task another gateway still holds unsent from a sent one, and
  closes it as lost. `OnlyASentCallIsSpent` holds for a worker that stays at its gateway.
- The ids a worker reports are taken as rows of its project. An id that cannot be one is dropped before any step
  here, so its order does not matter.
- One worker per run. Two workers would only add tasks that no rule connects.
