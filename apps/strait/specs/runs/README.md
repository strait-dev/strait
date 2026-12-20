# Run lifecycle model

`Runs.tla` models one job run, the processes that write it, and the `WHERE` clauses those writes
pass through. The [claim model](../claim/README.md) looks closer at the ready events and the claim
statement.

```sh
cd apps/strait
everystate -workers auto -config specs/runs/Runs.cfg specs/runs/Runs.tla
```

Model last confirmed against the code at `89b4f1ee7` (audit of 2026-12-08; the earlier base was
`1367e999f`).

## Promises

Taken from [run-lifecycle.md](../../docs/architecture/run-lifecycle.md) and the code:

1. Only the 22 moves of `runMoves` happen, and a final state is never left. The table is not
   written in this model: `RunMovesLegal` takes it from [`common/RunFSM.tla`](../common/README.md), which
   `TestSpecsRunFSMMatchesDomain` compares with `internal/domain/run_state.go`.
2. A run whose executor dies is eventually requeued or ended.
3. Concurrent complete, fail, cancel, expiry and reaper writes on one run produce one final write.
4. An executor, the reaper, or the code holding a run token writes only under the current claim,
   so one executor is told it ended the run and every retry spends one attempt.
5. The reaper spares an executor that is heartbeating.
6. A replay does not write the run it is made from. The new run starts as any run does, at
   attempt 1, which the other promises cover.
7. A wait is ended only by what it waits for: an event queues a run that opened an event wait, the
   wake time queues a snoozed run, and a finished dependency queues a run held on dependencies that
   never started.
8. A failure no retry can help (non-retryable, poison pill, spent snooze budget) ends the run
   at once, and `dead_letter` after a retryable failure still means the attempts are spent. When the
   dead-letter queue is full the run ends `failed` instead of `dead_letter`, from the executor and
   from the reaper.
9. Retention deletes only final runs, and every write after the delete finds no row.
10. Liveness (`RunsLive.cfg`, under fair loops, timers, wakes and operators): a run reaches a final
    state, a timer that is set fires, and a queued run is claimed or moved on.

## Configurations

| File | Model | Checks | Result |
|---|---|---|---|
| `Runs.cfg` | the code, HTTP mode | every property | holds, 103,464 distinct states |
| `RunsWorkerMode.cfg` | the code, worker mode | every property | holds, 182,292 distinct states |
| `RunsAttempts.cfg` | the code, 3 attempts and 2 faults | the attempt properties | holds, 942 distinct states |
| `RunsFull.cfg` | the code with every path that writes `runs.state` (dependency holds, snooze, non-retryable endings, the dead-letter cap, bulk cancel, retention) | every safety property | holds, 695,405 distinct states |
| `RunsLive.cfg` | the same, with the loops and wakes fair | `Terminates`, `TimersFire`, `QueuedMovesOn` | holds, 6,198 distinct states |
| `RunsBroken*.cfg` | one guard removed | the property that guard keeps | must fail |
| `RunsWorkflow.cfg` | a run of kind workflow (`"workflow"` in `Features`), with `beatWorkflow`, `workflowRules` and `sdkScope`, and the SDK routes on | every property | holds, 4,332 distinct states (the SDK routes are refused, so they add none) |
| `RunsBrokenWorkflowBeat.cfg` | a workflow run without `beatWorkflow` | `ReaperSparesHealthyExecutor` | must fail |
| `RunsBrokenWorkflowRetry.cfg` | a workflow run with `beatWorkflow`, without `workflowRules` | `DeadLetterOnlyWhenSpent` | must fail |
| `RunsBrokenWorkflowSdk.cfg` | a workflow run without `sdkScope`: `/complete`, `/fail` and `/wait-for-event` take the token of its call | `EngineAloneMovesWorkflow` | must fail |

## What the guards are for

`Guards` names the conditions of the code. Each `Broken` configuration removes one:

| Configuration | Guard removed | What then happens |
|---|---|---|
| `RunsBroken.cfg` | `state`: a move requires the state it read | a cancel that read `queued` overwrites the `completed` run |
| `RunsBrokenUnfenced.cfg` | `claim`: executor and reaper writes require the claim's `ready_generation` | a stalled attempt 1 returns and ends or requeues attempt 2's claim |
| `RunsBrokenSdkUnfenced.cfg` | `sdkClaim`: SDK writes require the generation in the run token | a run is paused, resumed and claimed again on the same attempt, and the paused execution completes it |
| `RunsBrokenResume.cfg` | `release`: pause and resume raise `ready_generation` | the resumed claim has the generation of the paused one, so both executions can end it |
| `RunsBrokenReplay.cfg` | `newRun`: a replay creates a new run | a dead letter requeued in place leaves a final state |
| `RunsBrokenSilence.cfg` | `silence`: the reaper's write requires no heartbeat since its scan | the holder heartbeats after the scan and the run is taken from it |
| `RunsBrokenSharedHeartbeat.cfg` | `attemptHeartbeat`: each attempt has its own heartbeat | a fresh claim looks stale because of the previous attempt's heartbeat |
| `RunsBrokenWorkerOrphan.cfg` | `reapOrphan`: the reaper takes worker-mode runs with no open task | an engine that dies between claim and task leaves the run `running` forever |
| `RunsBrokenWaitKind.cfg` | `waitKind`: a wake looks at the state alone | an event, a wake time or a finished dependency queues a waiting run that waits for something else |
| `RunsBrokenPurge.cfg` | `purgeFinal`: retention deletes by age alone | an unfinished run is deleted |
| `RunsBrokenReplayMoves.cfg` | `newRun` again, read through the shared table | `dead_letter` to `queued` is not an edge of `runMoves` |
| `RunsBrokenLiveNoProgress.cfg` | the loops, timers and wakes are not fair | a run waits forever |

## Workflow runs

A workflow run shares the claim, the attempt and the move table of a job run, and two things
differed. `executeInner` handed it to `executeWorkflowCall` before `RegisterClaim`, so its call
beat only when a journal save renewed the attempt: a call that saved nothing for `STALE_THRESHOLD`
(20 s, under the 60 s default call timeout) was reaped while it ran (`RunsBrokenWorkflowBeat.cfg`).
And `reapStale` read the attempts from the jobs, where the definition of a workflow run is not, so
a stale workflow run was dead-lettered on its first attempt (`RunsBrokenWorkflowRetry.cfg`). Both
fixes are in the code: `executeWorkflowCall` registers the claim with the heartbeat (`beatWorkflow`),
and the job reaper leaves workflow runs to the sweep of workflow calls, which judges an attempt by
its lease alone and retries the run by its own `max_attempts` (`workflowRules`,
`store.ListStaleWorkflowCalls`, `workflows.LeaseSweep`).

## Bounds

One run; `max_attempts` 2 (3 in `RunsAttempts.cfg`); 3 claims (5 in `RunsLive.cfg`, one for every
attempt, snooze and wake); 1 executor that goes silent or dies (2 in `RunsAttempts.cfg`); 1 replay;
1 pause or wait; 1 snooze; 1 cancel request. Time is not numeric: a retry or a wake is "due or
not", a heartbeat is "fresh or older than `STALE_THRESHOLD`". Because every timer may fire, and
every heartbeat may age, at any step, a clock that jumps forward is the same set of steps taken
one after the other, and the model reaches every state such a jump reaches. A clock that runs
backward is not modelled: the code takes every time it compares against from the database (`now()`),
so nothing in a run's life reads two clocks.

A crash is modelled where the code has more than one commit: an executor that dies after its
claim (`Die`), the reaper between its scan and its write (`ReaperList` to `ReaperRequeue`), the
canceler between its read and its write, and the engine between a claim and the open task
(`SweepRecover`). The writes that the code makes in one statement or one transaction are one
step, so a crash before the commit changes nothing and a crash after it is the next step. The work
that follows a commit in the same process and is not repaired by a loop is not part of this model:
the release of runs held on dependencies is, in [depwait](../depwait/README.md).

## What each action stands for

| Action or operator | Code |
|---|---|
| `Moves` | `runMoves`, `internal/domain/run_state.go` |
| `From`, `Holds`, `WriteFinal`, `WriteQueued` | `Queries.moveRun`, `internal/store/run_moves.go`: one statement on `runs` that also writes the attempt, slot, timeline and outbox rows |
| answer `nil` when already there | `Queries.UpdateRunStatus`, `runAlreadyMoved`, `internal/store/run_moves.go` |
| `Claim` | `PgQueQueue.claimBatch`, `internal/queue/pgque_claim.go` |
| `PromoteDue` | `store.ActivateScheduledRuns`, `internal/store/run_promotion.go` |
| `RetryComesDue`, `PromoteRetry` | `store.ReleaseDueRetries`, run by `PgQueQueue.ActivateDueRuns`, `internal/queue/pgque_ready.go` |
| `Succeed` | `handleSuccessWithStats`, `completeRunWithWebhook`, `internal/worker` |
| `FailLast` | `handleFailure`, `handleTimeout`, `internal/worker` |
| `FailRetry` | `requeueRunForRetry`, `internal/worker/executor_retry.go`: one write sets the state, attempt and `next_retry_at` |
| `SdkComplete`, `SdkFail` | `handleSDKComplete`, `handleSDKFail`, `internal/rest/sdk_terminal.go`; `runTokenAuth`, `internal/rest/sdk.go`; `UpdateRunStatusForActiveRun`. With the guard "sdkScope", `admitRunToken` refuses them on a workflow run (`workflowRunTokenScope`, `GetRunTokenState` reads `runs.kind`) |
| `SdkWait`, `Wake` | `handleSDKWaitForEvent`, `handleSDKSpawn`; the event or child that moves the run back to `queued` |
| `DeadlinePasses` | `TimerDriver.timeOutRuns`, `internal/pipelines/timers.go`, fired by the run's `run_deadline` timer |
| `Flush` | `HeartbeatManager.flush`, `internal/worker/heartbeat.go`; `runHeartbeatSQL`, `internal/store/run_moves.go`. A beat of a workflow call whose lease a journal save renewed less than a third of it ago writes nothing: the lease is `fresh` already, which is what `Flush` leaves (`TestWorkflowCallBeat_SkipsALeaseRenewedInItsLastThird_RUNS092`) |
| `Age`, `Silence`, `Die`, `Recover` | environment: time, GC pauses, partitions, crashes |
| `ReaperList` | `Queries.ListStaleRuns`, `internal/store/runs.go` |
| `ReaperDecide`, `ReaperRequeue`, `ReaperCrash` | `reapStale`, `requeueStaleMove`, `crashStaleMoves`, `internal/scheduler/reaper.go`; `store.RunMove.Claim` and `.Silence` |
| `ExpireList`, `ExpireWrite` | `reapExpired`, `internal/scheduler/reaper.go`; `Queries.ListExpiredRuns` |
| `CancelRead`, `CancelWrite` | `JobKind.Cancel`, `internal/runs/job_kind.go` |
| `Replay` | `JobKind.Replay`, `internal/runs/job_kind.go`; `Queries.ReplayDeadLetter`, `internal/store/dlq.go` |
| `Pause` | `JobKind.Pause`, `internal/runs/job_kind.go`; `MarkJobRunsPausedByPipelineRun`, `internal/store/run_moves.go` |
| `Resume` | `handleResumeRun`, `internal/rest/runs.go`; `store.RequeuePausedRuns`, `internal/store/run_promotion.go` |
| `AssignTask` | `CreateWorkerTask`, `internal/workers/dispatch.go` |
| `SweepRecover` | `requeueLostWorkerRunsSQL`, `internal/store/workers.go` |
| `FailLast` with `Ends` | `deadLetterTarget`, `Cap.Target`, `internal/worker/executor_failure.go`, `internal/deadletter/deadletter.go` |
| `FailNow` | `refuseRun`, `internal/worker/executor_limits.go`; `handleSystemFailure`; a failure the retry policy never retries, `internal/domain/retry_policy.go` |
| `Snooze` | `snoozeRun`, `waitRun`, `moveToWaiting`, `internal/worker/executor_snooze.go`; `SnoozeRunWithLock`, `internal/store/run_moves.go` |
| `WakeSnoozed` | `WakeSnoozedRuns`, `internal/store/run_promotion.go` |
| `DepRelease` | `tryReleaseDependencyRuns`, `internal/pipelines/callback.go`; `ListWaitingRunsByJobIDs`, `internal/store/job_dependencies.go` |
| Starts in `waiting` | `holdForDependencies`, `internal/rest/trigger_immediate.go`, for single and bulk triggers and event dispatch; `createWaiting`, `internal/runs/trigger.go` |
| `BulkCancel` | `BulkCancelRuns`, `internal/store/run_moves.go` |
| `Purge` | `DeleteRetainedRuns`, `internal/store/sweeps.go` |

## Left out

- Writes a waiting run's last holder may still make (logs, checkpoints, state): they change no
  run state.
- `waiting` to `running`, which the code allows and nothing does.
- Restart, force-disconnect, pipeline cancel, the cost-budget hold and its release (see
  [budgets](../budgets/README.md)), and the endpoint gate (see [gatepark](../gatepark/README.md)).
- The dead-letter cap's own race: the count and the move are not one step, so runs that end together
  can pass a cap by as many as there are of them. The model lets the cap say yes or no at any time.
- Project suspension. No claim, executor write or reaper write reads `projects.suspended_at`: a
  suspended project's queued runs still run, and only new runs and writes through the API are
  refused. Project deletion refuses unfinished runs and serializes with run creation on the
  project row; [purge](../purge/README.md) and [project-state](../project-state/README.md) model it.
- Project deletion, which refuses unfinished runs and serializes with run creation and replay on
  the project row (`runProjectLock`, `internal/store/run_sql.go`).
- Concurrency limits, priorities and the PgQue event log. `Claim` is enabled whenever the claim
  statement would accept the run, assuming some loop eventually sends its ready event.
- gRPC task results (`FinalizeWorkerRunResult`), which rely on the open worker task and not on the
  claim generation, and reconnect reconciliation.
- `acks` counts executors told they ended the run. A reaper or SDK write that reached the same final
  state under the same claim is not counted, and the executor is still told `nil`.
- The stale-worker sweep matches a task to a run by run id, not by attempt.
- Transaction isolation inside one statement: each is one atomic step. Webhook delivery, pipeline
  callbacks and usage meters are not modelled.
- The SDK handler's read before its write is folded into the write, whose guard decides.
