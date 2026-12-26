# Executor drain model

`Drain.tla` models one executor process that claims and runs jobs while SIGTERM arrives, and a
cancel that commits between a claim and the call to the customer. The
[run lifecycle model](../runs/README.md) covers what the database refuses; this one covers what the
process itself must not drop.

```sh
cd apps/strait
everystate -config specs/drain/Drain.cfg specs/drain/Drain.tla
```

## Promises

1. Every run the process claimed is handed to the pool and finished by it.
2. A run in the pool is heartbeating until it finishes.
3. The lifecycle event of a run that finishes during the drain reaches its subscribers.
4. A run that was canceled when the executor last looked is not sent.
5. A drain returns.

## Configurations

| File | Model | Result |
|---|---|---|
| `Drain.cfg` | the code | every promise holds, 1,653 distinct states |
| `DrainBroken*.cfg` | one guard removed | the promise that guard keeps fails |
| `DrainFindingSendWindow.cfg` | the code, "no call starts after a cancel commits" | fails |
| `DrainBrokenWorkflowBeat.cfg` | `r2` a workflow run whose claim is not registered | `BusyRunsBeat` fails |
| `DrainWorkflow.cfg` | `r2` a workflow run whose claim is registered (`beatWorkflow`) | every promise holds, 1,653 distinct states |

| Configuration | Guard removed | What then happens |
|---|---|---|
| `DrainBrokenSignalCutsClaim.cfg` | `pollOutlivesSignal`: the claim runs on a context SIGTERM does not cancel | a committed claim whose reply is never read leaves a `running` run nothing executes |
| `DrainBrokenPartialClaim.cfg` | `keepPartial`: a failed claim keeps what the poll already claimed | runs of the first route or project are dropped |
| `DrainBroken.cfg` | `claimStopsFirst`: the pool stops after the poll loop | a claimed run is submitted to a stopped pool |
| `DrainBrokenBeats.cfg` | `beatWhileBusy`: heartbeats end when the pool is idle | a draining run looks lost and is dispatched again |
| `DrainBrokenEarlyClose.cfg` | `closeAfterIdle`: the event channel closes once the pool is idle | a run finishing in the drain announces nothing |
| `DrainBrokenNoCheck.cfg` | `checkBeforeSend`: the executor looks for a cancel before it sends | a canceled run is sent |

`Workflows` names the runs of kind workflow. `executeInner` hands such a run to
`executeWorkflowCall` before it registers the claim with the heartbeat sender, so a workflow call
beats only when its journal save renews the attempt (the save statement of `internal/store/workflow_journal.go`, at most once a third of the
lease). A call that saves nothing for `STALE_THRESHOLD` (20 s by default, under the 60 s default
call timeout) looks lost to the reaper, which finds no job for the run and moves it to `dead_letter`
with "heartbeat lost". `DrainBrokenWorkflowBeat.cfg` was that finding. The fix, `beatWorkflow`, is in the code: `executeWorkflowCall` registers the claim, and the sweep of workflow calls judges an attempt by its lease alone (`store.ListStaleWorkflowCalls`), which the heartbeat renews.

The first finding is the window every check-then-send has: a cancel that commits after the look and before
the request leaves is not seen. Closing it needs a lock held across the call to the customer.

## Bounds

Two runs; one SIGTERM; any number of polls and cancels. The drain deadline is left out: what is
still in flight when it ends is left to lease recovery, which the claim model covers.

## What each action stands for

| Action | Code |
|---|---|
| `StartPoll`, `EndPoll`, `StopLoop` | `Executor.Run`, `doPoll`, `internal/worker/executor_lifecycle.go` |
| `ClaimCommit`, `ClaimReply`, `SignalCutsClaim` | `Executor.poll` calling `dequeueRuns`, `internal/worker/executor_poll.go` |
| `LaterClaimFails` | `dequeueAcrossPartitions`, `appendWorkerRuns`, `internal/worker/executor_dequeue.go` |
| `Submit` | `pool.Submit` in `Executor.poll` |
| `StopPool` | `Executor.Drain`: `stopClaiming`, then `Pool.Shutdown` |
| `Cancel` | `JobKind.Cancel`, `internal/runs/job_kind.go` |
| `Check` (HTTP) | `Executor.recordCall`, `internal/worker/executor_cancel.go` (`Queries.RecordCallsSent`, and `Queries.RecordCallSent` for a batch that met a lock) |
| `Check` (worker mode) | `Queries.CreateWorkerTask`, `internal/store/workers.go` |
| `Send` | `dispatch.Call`, `dispatch.Fallback`, `Executor.callWorker` |
| `Finish` | the outcome handlers of `internal/worker` and `Executor.emit` |
| `Deliver` | `Executor.runEventLoop`, `internal/worker/executor_event_pipeline.go` |
| `StopBeats`, `CloseChannel` | `HeartbeatManager.runWhileBusy`, then `close(e.eventCh)` in `Executor.Run` |
| `Return` | `Executor.Shutdown` waiting for `background` |
