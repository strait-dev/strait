# Run lifecycle model

`Runs.tla` models one job run, the processes that write it, and the `WHERE` clauses those writes
pass through. The [claim model](../claim/README.md) looks closer at the ready events and the claim
statement.

```sh
cd apps/strait
everystate -workers auto -config specs/runs/Runs.cfg specs/runs/Runs.tla
```

Model last confirmed against the code at `1367e999f`.

## Promises

Taken from [run-lifecycle.md](../../docs/architecture/run-lifecycle.md) and the code:

1. Only the 22 moves of `runMoves` happen, and a final state is never left.
2. A run whose executor dies is eventually requeued or ended.
3. Concurrent complete, fail, cancel, expiry and reaper writes on one run produce one final write.
4. An executor, the reaper, or the code holding a run token writes only under the current claim,
   so one executor is told it ended the run and every retry spends one attempt.
5. The reaper spares an executor that is heartbeating.
6. A replay does not write the run it is made from. The new run starts as any run does, at
   attempt 1, which the other promises cover.

## Configurations

| File | Model | Checks | Result |
|---|---|---|---|
| `Runs.cfg` | the code, HTTP mode | every property | holds, 82,742 distinct states |
| `RunsWorkerMode.cfg` | the code, worker mode | every property | holds, 154,922 distinct states |
| `RunsAttempts.cfg` | the code, 3 attempts and 2 faults | the attempt properties | holds, 942 distinct states |
| `RunsBroken*.cfg` | one guard removed | the property that guard keeps | must fail |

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

## Bounds

One run; `max_attempts` 2 (3 in `RunsAttempts.cfg`); 3 claims; 1 executor that goes silent or dies
(2 in `RunsAttempts.cfg`); 1 replay; 1 pause or wait; 1 cancel request. Time is not numeric: a
retry is "due or not", a heartbeat is "fresh or older than `STALE_THRESHOLD`".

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
| `SdkComplete`, `SdkFail` | `handleSDKComplete`, `handleSDKFail`, `internal/api/sdk_terminal.go`; `runTokenAuth`, `internal/api/sdk.go`; `UpdateRunStatusForActiveRun` |
| `SdkWait`, `Wake` | `handleSDKWaitForEvent`, `handleSDKSpawn`; the event or child that moves the run back to `queued` |
| `DeadlinePasses` | `reapRunDeadlines`, `internal/scheduler/reaper_run_deadline.go` |
| `Flush` | `HeartbeatManager.flush`, `internal/worker/heartbeat.go`; `runHeartbeatSQL`, `internal/store/run_moves.go` |
| `Age`, `Silence`, `Die`, `Recover` | environment: time, GC pauses, partitions, crashes |
| `ReaperList` | `Queries.ListStaleRuns`, `internal/store/runs.go` |
| `ReaperDecide`, `ReaperRequeue`, `ReaperCrash` | `reapStale`, `requeueStaleMove`, `crashStaleMoves`, `internal/scheduler/reaper.go`; `store.RunMove.Claim` and `.Silence` |
| `ExpireList`, `ExpireWrite` | `reapExpired`, `internal/scheduler/reaper.go`; `Queries.ListExpiredRuns` |
| `CancelRead`, `CancelWrite` | `handleCancelRun`, `internal/api/runs.go` |
| `Replay` | `newReplayRun`, `internal/api/replay.go`; `Queries.ReplayDeadLetter`, `internal/store/dlq.go` |
| `Pause` | `handlePauseRun`, `internal/api/runs.go`; `MarkJobRunsPausedByWorkflowRun`, `internal/store/run_moves.go` |
| `Resume` | `handleResumeRun`, `internal/api/runs.go`; `store.RequeuePausedRuns`, `internal/store/run_promotion.go` |
| `AssignTask` | `CreateWorkerTask`, `internal/api/grpc/dispatch.go` |
| `SweepRecover` | `requeueLostWorkerRunsSQL`, `internal/store/workers.go` |

## Left out

- Writes a waiting run's last holder may still make (logs, checkpoints, state): they change no
  run state.
- `waiting` to `running`, which the code allows and nothing does.
- Snooze, restart, force-disconnect, bulk cancel, workflow cancel, the dead-letter cap, poison pill,
  non-retryable failures and `system_error`.
- Project deletion, which refuses unfinished runs and serializes with run creation and replay on
  the project row (`runProjectLock`, `internal/store/run_sql.go`).
- Concurrency limits, priorities and the PgQue event log. `Claim` is enabled whenever the claim
  statement would accept the run, assuming some loop eventually sends its ready event.
- gRPC task results (`FinalizeWorkerRunResult`), which rely on the open worker task and not on the
  claim generation, and reconnect reconciliation.
- `acks` counts executors told they ended the run. A reaper or SDK write that reached the same final
  state under the same claim is not counted, and the executor is still told `nil`.
- The stale-worker sweep matches a task to a run by run id, not by attempt.
- Transaction isolation inside one statement: each is one atomic step. Webhook delivery, workflow
  callbacks and usage meters are not modelled.
- The SDK handler's read before its write is folded into the write, whose guard decides.
