# Stopped calls

A call to a worker can end while its answer is on the way: the run is canceled, its time is up, or the
process shuts down. The worker may also lose its stream and come back with calls that are closed by then
and calls that are open. The model has the end of the wait, the answer that crosses it, and the two messages
that tell a worker that nobody waits for a call any more.

## Promises

1. An answer that is stored or being stored when the wait ends is the outcome of the call (`StoredAnswerWins`), and an
   outcome is an answer only when one is stored (`AnswerIsStored`).
2. No `cancel_task` and no stale assignment error is about a call that is open, so an open call goes on
   (`OpenCallGoesOn`). A message changes no row and ends no wait (`MessagesEndNothing`).
3. A worker that is connected, or comes back, does not run a closed call to its end: it is told
   (`ClosedCallIsStopped`).
4. An answer is kept, or the worker is told that it was dropped (`EveryAnswerIsHeard`).
5. A stored answer is applied to the run or kept beside its attempt (`StoredAnswerSettles`), also when the finalizer
   of the process fails or the process ends: then the sweep takes it.
6. A dispatch does not wait for ever for a call that its worker lost in a restart: the call goes back to the queue
   (`GoneCallGoesBack`). A call that the worker came back with and named is not taken from it (`NamedCallIsKept`).

## What each action stands for

| Action | Code |
|---|---|
| `Leave` | the end of the context in `WorkerDispatch`: `DeregisterAssignment`, which waits for the lock of the run, then the look at the result channel |
| `CloseRow` | `closeUnansweredTask`: `CloseUnansweredWorkerTask`, which closes a task only while it has no answer |
| `SendCancel` | `sendCancel` to `currentStream` of the registry. For an engine the gateway does it: `passOnCancels` |
| `Stop` | `stopTask` of `Sender`: `CancelWorkerTask`, then `storedAnswer` when the task was closed before |
| `See` | the result channel of `WorkerDispatch`, or `answered` in `settle` of `Sender` |
| `EndRun` | the executor's move of the run |
| `BeginStore`, `EndStore` | `SendAfterHandoff` of `ResultChannelRegistry`, under `lockRun`: `RecordWorkerAnswer`, then the channel |
| `Store` | `settleUnawaitedResult`, `takeGatewayAnswer` in a gateway, and `keepLateAnswer` for a call that is closed, which calls `tellStale` for an answer it drops |
| `Finalize` | `finalizeStored` |
| `Sweep` | `RecoverLateResults`, over `ClaimRecoverableWorkerTaskResults` |
| `Deliver` | the send loop of the stream |
| `StreamEnds` | `cleanupRegistration`, or `releaseLostStream`, which leaves the calls open, as `finalizeDisconnect` does when its statement fails |
| `Connect` | the registration of a stream, and the answers it reports: `reconcileInFlightTasks`. When the old stream has not ended yet, `Register` replaces it, and its end is dropped |
| `GiveBack` | the timer of `WorkerDispatch`, `lostStreamGrace` after its stream was replaced: `runsCall`, then `requeueSupersededTask` |
| `Settle` | `settleEarlierTasks`: the statement of `TakeOverWorkerTasks`, which returns the open calls of other processes and, in `OwnOpen`, those of this one. Then `stopClosedCalls` |

## Configurations

| Configuration | What it is | Result |
|---|---|---|
| `StoppedCalls.cfg` | one process dispatches and has the stream | holds, 234,442 distinct states |
| `StoppedCallsGateway.cfg` | an engine waits and a gateway has the stream | holds, 38,122 distinct states |
| `StoppedCallsBroken.cfg` | the process does not look at the result channel again when the wait ends | breaks `StoredAnswerWins`: the worker did its work and the run says it timed out |
| `StoppedCallsBrokenEngine.cfg` | the same for an engine, which does not read the row again | breaks `StoredAnswerWins` |
| `StoppedCallsBrokenNoWait.cfg` | the end of the wait does not wait for an answer that is being stored | breaks `StoredAnswerWins`: the answer goes into a channel that nobody reads any more |
| `StoppedCallsBrokenOldStream.cfg` | the cancel goes to the stream the call was sent on | breaks `ClosedCallIsStopped`: the worker came back before its call was closed and runs it to the end |
| `StoppedCallsBrokenSilent.cfg` | a registration says nothing about the closed calls it names | breaks `ClosedCallIsStopped` |
| `StoppedCallsBrokenOwnCalls.cfg` | a registration takes only the calls of other processes for open | breaks `OpenCallGoesOn`: a reconnect stops every call of a process that dispatches itself |
| `StoppedCallsBrokenNoStale.cfg` | an answer is dropped without a word | breaks `EveryAnswerIsHeard` |
| `StoppedCallsBrokenOverwrites.cfg` | the end of the wait closes the row whatever its status is | breaks `StoredAnswerSettles`: the answer came after the last look and before the close, the finalizer fails, and the sweep looks for rows that say `result_received` |
| `StoppedCallsBrokenNoTimer.cfg` | the timer starts only when a stream is given up, not when a newer one replaces it | breaks `GoneCallGoesBack`: the worker restarts before the server saw its old stream end, and reports nothing |
| `StoppedCallsBrokenTakesNamed.cfg` | the timer does not ask whether the worker has the call | breaks `NamedCallIsKept` |

## Bounds and limits

Two calls of one worker. The passing configurations lose the stream twice, and the others once.

- What an answer does to the run is [workerresult](../workerresult/README.md): an answer that is stored between
  the end of the wait and the move of the run is applied by whoever is first, and the other one is refused.
- Slots are [workerslots](../workerslots/README.md) and [gatewayslots](../gatewayslots/README.md).
- A cancel queue that is full closes the stream of the worker, which then comes back. That is `Break` here.
- Which gateway passes a cancel on, and a gateway that dies, are in [gatewayroute](../gatewayroute/README.md).
- A worker that is away for longer than the 30 s of the timer loses its calls, and is told when it comes back.
- A restart is only in the configurations of one process. For an engine, the gateway closes the calls of earlier
  streams that a registration does not name.
- A worker that ignores a `cancel_task`. Its answer is refused like any other.

## Run

```sh
cd apps/strait/specs/stoppedcalls
everystate StoppedCalls.tla                                         # exit 0
everystate -config StoppedCallsBroken.cfg StoppedCalls.tla          # exit 12, StoredAnswerWins
```
