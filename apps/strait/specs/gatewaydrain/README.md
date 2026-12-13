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
8. Every drain ends with the process (`DrainEnds`), and every move of the run is in the move table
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

## Which function will do each action

The drain is not built. The statements and functions that exist are named; "new" is what the drain
has to add. Rename this section to "What each action stands for" when it is built, so that
`internal/docscheck` checks the names.

| Action | Code |
|---|---|
| `ClaimRun`, `ReadWorkers`, `ReadExpires` | the executor's claim and the choice in `Sender`, both from the cached read of `LiveWorkers`, which skips a worker that is not active |
| `Route` | `Sender`: `CreateWorkerTasks` |
| `NoWorker` | `ErrNoWorkerForQueue`: the executor requeues the run |
| `Unreachable` | `maxReroutes` in `Sender`, which returns `ErrWorkerGone` |
| `Apply`, `Reroute`, `EndLost`, `Withdraw`, `GiveUp` | the cases of `settle` in `Sender` |
| `Cancel` | `stopTask`: `CancelWorkerTask` |
| `Claim` | `ClaimGatewayTasks` in the gateway's delivery loop. New: the loop stops claiming at the flag |
| `Send` | the hand-over of a claimed task to the send loop of its stream. New: it reads the flag under the lock that sets it |
| `DeclineHeld` | `DeclineGatewayTasks` for the claimed ids |
| `DeclineRows` | new: a statement that closes the unclaimed rows of one gateway as declined without claiming them |
| `TellCancel` | `ListGatewayCancels`, the cancel message, `FinishGatewayCancels` |
| `Store` | the result handler of the stream: `MarkWorkerTaskResultReceivedByAssignment` |
| `StartWrite`, `EndWrite` | the liveness flush, and the registration's write of the worker's row |
| `StartDrain` | new: the flag of the registry, set when the process gets SIGTERM |
| `Mark` | new: one statement over the `workers` rows that name this gateway, after the flush under way |
| `Tell` | new: `DrainNotice` on every stream |
| `EndIdle` | new: the gateway ends a stream with nothing left to do |
| `GraceEnds` | new: the gateway ends the streams that are left after `WORKER_DRAIN_TIMEOUT` |
| `Notice` | the disconnect cleanup of a stream |
| `Exit` | the shutdown of the process. New: it waits for the handlers before it stops the gRPC server by force |
| `Connect` | the registration of a stream. New: it is refused at the flag, and one that passed the flag before it checks again after its row write |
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
everystate -config GatewayDrainBroken.cfg GatewayDrain.tla              # exit 12, NoAttemptSpentUnsent
everystate -config GatewayDrainBrokenStillSends.cfg GatewayDrain.tla    # exit 13, NothingNewInADrain
everystate -config GatewayDrainBrokenDeclineFirst.cfg GatewayDrain.tla  # exit 12, NoAttemptSpentUnsent
everystate -config GatewayDrainBrokenLateWrite.cfg GatewayDrain.tla     # exit 12, NoAttemptSpentUnsent
everystate -config GatewayDrainBrokenLateConnect.cfg GatewayDrain.tla   # exit 12, NoAttemptSpentUnsent
everystate -config GatewayDrainBrokenClaims.cfg GatewayDrain.tla        # exit 12, NoAttemptSpentUnsent
everystate -config GatewayDrainBrokenCutsAnswer.cfg GatewayDrain.tla    # exit 12, AnswerInADrainCounts
everystate -config GatewayDrainBrokenDropsCancel.cfg GatewayDrain.tla   # exit 13, CancelReachesTheWorker
```

The main configuration has two gateways and drains one of them: 1,605 distinct states. The rolling one
has three gateways and drains two of them, with three attempts: 85,556. The third drains one of three
and kills one, which may be the one that drains: 61,044.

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

## Bounds and limits

One run, one worker, at most three attempts and three tasks for each attempt.

- One worker stands for all of them. How a worker is chosen and its free slots are left out.
- Times are left out. The grace may end at any moment after the notice, and an engine may act on an old
  read of the workers at any moment.
- Lost notifications, the two steps of a claim, a worker that loses its stream and an engine that dies
  are in gatewayroute. A network that stops without closing a connection is in neither.
- A drain that the worker asks for is left out. It is steps 2 to 4 for one stream.
- A database that does not answer for longer than the grace ends the process by force, which is a kill.
- A worker that closes its connection right after it sends an answer may lose that answer: nothing tells
  it that the answer was stored. The model has a worker that waits for the end of its stream.
