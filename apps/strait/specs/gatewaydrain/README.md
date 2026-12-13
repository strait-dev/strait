# Gateway drain

## Promise

A deploy stops a gateway with SIGTERM while an engine sends runs to its worker and the worker answers.
The gateway takes no new task, gives back what it has not sent, lets the running tasks finish for a
grace period, ends the stream and exits. The worker connects to another gateway.
[gatewayroute](../gatewayroute/README.md) is the model of the delivery itself, and the names here mean
what they mean there.

1. A gateway that drains sends its worker no new task (`NothingNewInADrain`).
2. A worker gets a task at most once, and at most one task of an attempt (`SentOnce`). A run has at
   most one open task (`OneOpenTask`).
3. A task that was given back was never sent and never will be (`TakenBackIsNeverSent`).
4. Every task that was sent finishes or its run is tried again, and no run is lost (`RunFinishes`,
   `EveryAttemptEnds`). A drain costs a run one attempt at most.
5. No attempt is spent on a task the worker never got (`NoAttemptSpentUnsent`). Only a killed gateway
   can spend one.
6. An answer that reached a draining gateway counts (`AnswerInADrainCounts`).
7. A cancel that a draining gateway passes on reaches its worker (`CancelReachesTheWorker`,
   `CancelIsTold`).
8. A worker that shuts down gets no task after the gateway confirmed its request
   (`NothingAfterTheConfirmation`). Every request is confirmed (`AskIsConfirmed`), and the worker gets to leave
   (`WorkerLeaves`).
9. Every drain ends with the process (`DrainEnds`), and every move of the run is in the move table
   (`RunMovesLegal`).

The retry carries the key of the first attempt. That is not a property here: the key is a column of the
run and no action changes it, so a model has nothing to check. A crash test has to.

## The order of a drain

Each step names the configuration that fails without it.

1. **Refuse.** `/readyz` answers not ready. One flag is set under the registry's lock. From then on a
   registration is refused with `ERROR_CODE_DRAINING` (`GatewayDrainBrokenLateConnect`) and the server
   accepts no stream. A claim pass that is under way ends before the next step.
2. **Stop sending.** No task is handed to a stream after the flag. The flag and the hand-over take the
   same lock, so a task is either sent before the flag or never (`GatewayDrainBrokenStillSends`).
3. **Mark the workers.** Wait for every write of a worker's row that began before the flag: a liveness
   flush and a registration (`GatewayDrainBrokenLateWrite`). Then one statement sets every row that
   names this gateway to `draining`. Engines choose other workers from here on.
4. **Give back.** Only now decline the tasks that are queued and not sent, and the rows addressed to
   this gateway that nobody claimed (`GatewayDrainBroken`). Before step 3 the engine would choose the
   same gateway again and use up the attempt (`GatewayDrainBrokenDeclineFirst`). Unclaimed rows are
   declined in one statement and never claimed first (`GatewayDrainBrokenClaims`). This goes on until
   the process ends, because an engine that read the workers before step 3 may still write a row.
5. **Tell the workers.** Send `DrainNotice` with the grace period on every stream.
6. **Wait.** The delivery loop, the liveness writer, the storing of results and the passing on of
   cancels all go on (`GatewayDrainBrokenDropsCancel`). The gateway ends a stream by itself once
   the worker has no task, nothing is queued for it and no answer is half stored. A worker that ignores
   the notice is covered too.
7. **End the grace.** End every stream that is left. Its handler stores the answers it has read before
   the stream ends (`GatewayDrainBrokenCutsAnswer`), and its cleanup closes what the worker still had as
   lost. The gRPC server is stopped by force only after the handlers returned, because `Stop` closes the
   connections first.
8. **Exit.** Once every handler returned: the loops, then the ops listener, then the pools.

## A worker that shuts down

The worker asks for steps 2 to 4 on its own stream.

1. **Stop sending.** The hand-off of this stream takes no task any more
   (`GatewayDrainBrokenSendsAfterConfirmation`).
2. **Confirm.** Only then send `DrainConfirmed` (`GatewayDrainBrokenEarlyConfirmation`). The stream is in order,
   so every task that was sent arrives before it.
3. **Mark and give back.** The worker's row says `draining`, and the tasks queued for the stream are declined. The
   gateway goes on claiming for its other workers, so a row that an engine writes late for this one is claimed
   and declined.
4. **Leave.** The worker ends the stream when it has answered what it got. The cleanup waits for a claim pass that
   is under way, which declines what it took (`GatewayDrainBrokenEndsInAClaim`).

## What each action stands for

The drain is `drain` in `internal/workers/drain.go`. It calls `takeOutOfService` for steps 2 to 4,
`finishCalls` for steps 5 to 7 and `awaitHandlers` for the end of step 7.

| Action | Code |
|---|---|
| `ClaimRun`, `ReadWorkers`, `ReadExpires` | the executor's claim and the choice in `Sender`, both from the cached read of `LiveWorkers`, which skips a worker that is not active |
| `Route` | `Sender`: `CreateWorkerTasks` |
| `NoWorker` | `ErrNoWorkerForQueue`: the executor requeues the run |
| `Unreachable` | `maxReroutes` in `Sender`, which returns `ErrCallNotSent`. The code keeps the attempt and the run waits a second; the model counts the attempt as spent, so a drain that uses up the offers of a run is still found |
| `Apply`, `Reroute`, `EndLost`, `Withdraw`, `GiveUp` | the cases of `settle` in `Sender` |
| `Cancel` | `stopTask`: `CancelWorkerTask` |
| `Claim` | `ClaimGatewayTasks` in `deliver`, the pass of the gateway's delivery loop. From the flag on the pass is `passInDrain`, which claims nothing |
| `Send` | `claim` of the stream's hand-off, which the send loop asks for each task. It refuses one once `drain` was called, under the same lock |
| `DeclineHeld` | `takeUnsent`, then `DeclineGatewayTasks` for the claimed ids. For a worker that leaves: `takeUnsentOf`, or the pass itself when `deliver` finds no stream that takes the task |
| `DeclineRows` | `giveBack`: `DeclineUnclaimedGatewayTasks`, once at the mark, in each pass after it, and once more when every handler has returned |
| `TellCancel` | `ListGatewayCancels`, the cancel message, `FinishGatewayCancels` |
| `Store` | the result handler of the stream: `RecordWorkerAnswer` |
| `StartWrite`, `EndWrite` | the liveness `flush`, and `writeRow` around the registration's write of the worker's row |
| `StartDrain` | `startDrain` of `ConnectionRegistry`, called when the process gets SIGTERM |
| `Mark` | `markDraining`: `MarkGatewayDraining`, after `awaitRegistrations` and the flush under way. It is tried again until it is written or the grace ends |
| `Tell` | `tellDraining`: `DrainNotice` on every stream |
| `EndIdle` | `finishStreams` for each stream that `streamIdle` picks, every 50 ms |
| `GraceEnds` | `finishStreams` for the streams that are left after `WORKER_DRAIN_TIMEOUT` |
| `Notice` | the disconnect cleanup of a stream: `endStream`, which waits for `claiming` |
| `AskToLeave` | the worker's `DrainRequest` |
| `StopFor` | `drainStream` of `ConnectionRegistry`, and `MarkWorkerDraining` |
| `Confirm` | `confirmDrain`, then the send loop, which writes `DrainConfirmed` |
| `Leave` | the worker ends its side, and the gateway the other one after `endDelivery` gave back what was queued |
| `Exit` | the end of `drain`. It stops the gRPC server by force only after `awaitHandlers` |
| `Connect` | the registration of a stream. `Register` refuses it at the flag, and one that passed the flag before it checks again after its row write and then calls `releaseLostStream` |
| `Answer` | the worker's `TaskResult` |
| `LeaseEnds` | `workers.stream_lease_expires_at` passes |
| `Kill` | SIGKILL, or a stop that took longer than the platform allows |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/gatewaydrain
everystate GatewayDrain.tla                                             # exit 0
everystate -config GatewayDrainRolling.cfg GatewayDrain.tla             # exit 0
everystate -config GatewayDrainKill.cfg GatewayDrain.tla                # exit 0
everystate -config GatewayDrainWorkerLeaves.cfg GatewayDrain.tla        # exit 0
everystate -config GatewayDrainBroken.cfg GatewayDrain.tla              # exit 12, NoAttemptSpentUnsent
everystate -config GatewayDrainBrokenStillSends.cfg GatewayDrain.tla    # exit 13, NothingNewInADrain
everystate -config GatewayDrainBrokenDeclineFirst.cfg GatewayDrain.tla  # exit 12, NoAttemptSpentUnsent
everystate -config GatewayDrainBrokenLateWrite.cfg GatewayDrain.tla     # exit 12, NoAttemptSpentUnsent
everystate -config GatewayDrainBrokenLateConnect.cfg GatewayDrain.tla   # exit 12, NoAttemptSpentUnsent
everystate -config GatewayDrainBrokenClaims.cfg GatewayDrain.tla        # exit 12, NoAttemptSpentUnsent
everystate -config GatewayDrainBrokenCutsAnswer.cfg GatewayDrain.tla    # exit 12, AnswerInADrainCounts
everystate -config GatewayDrainBrokenDropsCancel.cfg GatewayDrain.tla   # exit 13, CancelReachesTheWorker
everystate -config GatewayDrainBrokenEarlyConfirmation.cfg GatewayDrain.tla       # exit 13, NothingAfterTheConfirmation
everystate -config GatewayDrainBrokenSendsAfterConfirmation.cfg GatewayDrain.tla  # exit 13, NothingAfterTheConfirmation
everystate -config GatewayDrainBrokenEndsInAClaim.cfg GatewayDrain.tla  # exit 12, NoAttemptSpentUnsent
```

The main configuration has two gateways and drains one of them: 1,605 distinct states. The rolling one
has three gateways and drains two of them, with three attempts: 85,556. The third drains one of three
and kills one, which may be the one that drains: 61,044. In `GatewayDrainWorkerLeaves.cfg` the worker shuts down once
and comes back, while one of two gateways may drain: 31,805.

Each broken configuration removes one guard:

- `GatewayDrainBroken.cfg` never gives back a task it has not sent. The stream ends, the cleanup calls
  the task lost, and the run pays an attempt for work nobody got.
- `GatewayDrainBrokenStillSends.cfg` hands a queued task to the stream after the flag.
- `GatewayDrainBrokenDeclineFirst.cfg` declines before the workers' rows say `draining`.
- `GatewayDrainBrokenLateWrite.cfg` marks the rows while an older write is under way. That write then
  sets the worker to active again.
- `GatewayDrainBrokenLateConnect.cfg` lets a worker register with a gateway that drains.
- `GatewayDrainBrokenClaims.cfg` claims the rows that arrive in a drain and then declines them. A worker
  that connects elsewhere between the two steps has the task closed as lost.
- `GatewayDrainBrokenCutsAnswer.cfg` ends a stream with an answer read and not stored.
- `GatewayDrainBrokenDropsCancel.cfg` closes a cancel in a drain without telling the worker.
- `GatewayDrainBrokenEarlyConfirmation.cfg` confirms before the stream stops sending.
- `GatewayDrainBrokenSendsAfterConfirmation.cfg` confirms, and the stream goes on sending queued tasks.
- `GatewayDrainBrokenEndsInAClaim.cfg` ends the stream of a worker while a claim pass has a task for it. The cleanup
  calls the task lost, and the run pays an attempt for work nobody got.

## Bounds and limits

One run, one worker, at most three attempts and three tasks for each attempt.

- One worker stands for all of them. How a worker is chosen and its free slots are left out.
- Times are left out. The grace may end at any moment after the notice, and an engine may act on an old
  read of the workers at any moment.
- Lost notifications, the two steps of a claim, a worker that loses its stream and an engine that dies
  are in gatewayroute. A network that stops without closing a connection is in neither.
- A worker that shuts down comes back as a new process, after the claim pass that was under way when it left. One that
  has only lost its stream may come back sooner, at another gateway. That is in gatewayroute.
- A gateway writes the confirmation before the worker's row. An engine may choose the worker until the row says
  `draining`. Its task is declined, and it looks for another worker.
- An `all` process drains its streams in the same order, without steps 3 and 4: it has no rows that engines
  address to it. Each of its dispatches sees the flag and puts a run it has not sent back in the queue.
- A database that does not answer for the whole grace leaves the workers' rows unmarked. The gateway then
  gives its tasks back all the same, and an engine may choose it again until the attempt ends.
- A worker that closes its connection right after it sends an answer may lose that answer: nothing tells
  it that the answer was stored. The model has a worker that waits for the end of its stream.
