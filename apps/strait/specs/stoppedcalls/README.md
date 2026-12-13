# Stopped calls

A call to a worker can end while its answer is on the way: the run is canceled, its time is up, or the
process shuts down. The worker may also lose its stream and come back with calls that are closed by then
and calls that are open. The model has the end of the wait, the answer that crosses it, and the two messages
that tell a worker that nobody waits for a call any more.

## Promises

1. An answer that is stored when the wait ends is the outcome of the call (`StoredAnswerWins`), and an
   outcome is an answer only when one is stored (`AnswerIsStored`).
2. No `cancel_task` and no stale assignment error is about a call that is open, so an open call goes on
   (`OpenCallGoesOn`). A message changes no row and ends no wait (`MessagesEndNothing`).
3. A worker that is connected, or comes back, does not run a closed call to its end: it is told
   (`ClosedCallIsStopped`).
4. An answer is kept, or the worker is told that it was dropped (`EveryAnswerIsHeard`).
5. A stored answer is applied to the run or kept beside its attempt (`StoredAnswerSettles`).

## What each action stands for

| Action | Code |
|---|---|
| `Leave` | the end of the context in `WorkerDispatch`: `DeregisterAssignment`, which waits for the lock of the run, then the look at the result channel |
| `CloseRow` | `markWorkerTaskFailedAfterAbort` |
| `SendCancel` | `sendCancel` to `currentStream` of the registry. For an engine the gateway does it: `passOnCancels` |
| `Stop` | `stopTask` of `Sender`: `CancelWorkerTask`, then `storedAnswer` when the task was closed before |
| `See` | the result channel of `WorkerDispatch`, or `answered` in `settle` of `Sender` |
| `EndRun` | the executor's move of the run |
| `BeginStore`, `EndStore` | `SendAfterHandoff` of `ResultChannelRegistry`, under `lockRun`: `RecordWorkerAnswer`, then the channel |
| `Store` | `settleUnawaitedResult`, `takeGatewayAnswer` in a gateway, and `keepLateAnswer` for a call that is closed, which calls `tellStale` for an answer it drops |
| `Finalize` | `finalizeStored` |
| `Sweep` | `RecoverLateResults`, over `ClaimRecoverableWorkerTaskResults` |
| `Deliver` | the send loop of the stream |
| `StreamEnds` | `cleanupRegistration`, or `releaseLostStream`, which leaves the calls open |
| `Connect` | the registration of a stream, and the answers it reports: `reconcileInFlightTasks` |
| `Settle` | `settleEarlierTasks`: the statement of `TakeOverWorkerTasks`, which returns the open calls of other processes and, in `OwnOpen`, those of this one. Then `stopClosedCalls` |

## Configurations

| Configuration | What it is | Result |
|---|---|---|
| `StoppedCalls.cfg` | one process dispatches and has the stream | holds, 57,780 distinct states |
| `StoppedCallsGateway.cfg` | an engine waits and a gateway has the stream | holds, 16,826 distinct states |
| `StoppedCallsBroken.cfg` | the process does not look at the result channel again when the wait ends | breaks `StoredAnswerWins`: the worker did its work and the run says it timed out |
| `StoppedCallsBrokenEngine.cfg` | the same for an engine, which does not read the row again | breaks `StoredAnswerWins` |
| `StoppedCallsBrokenNoWait.cfg` | the end of the wait does not wait for an answer that is being stored | breaks `StoredAnswerSettles`: the answer goes into a channel that nobody reads, and its row is closed |
| `StoppedCallsBrokenOldStream.cfg` | the cancel goes to the stream the call was sent on | breaks `ClosedCallIsStopped`: the worker came back before its call was closed and runs it to the end |
| `StoppedCallsBrokenSilent.cfg` | a registration says nothing about the closed calls it names | breaks `ClosedCallIsStopped` |
| `StoppedCallsBrokenOwnCalls.cfg` | a registration takes only the calls of other processes for open | breaks `OpenCallGoesOn`: a reconnect stops every call of a process that dispatches itself |
| `StoppedCallsBrokenNoStale.cfg` | an answer is dropped without a word | breaks `EveryAnswerIsHeard` |
| `StoppedCallsFindingOverwritten.cfg` | the code, with a finalizer that may fail | breaks `StoredAnswerSettles`, see below |
| `StoppedCallsFixedOverwritten.cfg` | the same with the suggested fix | holds, 23,614 distinct states |

## Finding: the end of a wait hides a stored answer

A process that dispatches itself stops waiting, finds no answer and goes on to close the row. The answer comes
between the two: it is stored in the row, which is still open, and the finalizer takes it.
`UpdateWorkerTaskStatus` then sets the status to `failed` whatever it was. If the finalizer fails, or the process
ends before it is done, the sweep should take the answer, but it looks for rows that say `result_received`.
Nobody applies the answer or keeps it. The fix is to close the row only while it is open, as
`CancelWorkerTask` does for an engine.

## Bounds and limits

Two calls of one worker. The passing configurations lose the stream twice, and the others once.

- What an answer does to the run is [workerresult](../workerresult/README.md): an answer that is stored between
  the end of the wait and the move of the run is applied by whoever is first, and the other one is refused.
- Slots are [workerslots](../workerslots/README.md) and [gatewayslots](../gatewayslots/README.md).
- A cancel queue that is full closes the stream of the worker, which then comes back. That is `Break` here.
- Which gateway passes a cancel on, and a gateway that dies, are in [gatewayroute](../gatewayroute/README.md).
- A call that `releaseLostStream` left open is given back after 30 s without an answer, also when the worker is
  back and runs it. The worker is told when it answers.
- A worker that ignores a `cancel_task`. Its answer is refused like any other.

## Run

```sh
cd apps/strait/specs/stoppedcalls
everystate StoppedCalls.tla                                         # exit 0
everystate -config StoppedCallsBroken.cfg StoppedCalls.tla          # exit 12, StoredAnswerWins
```
