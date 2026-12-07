# Run lifecycle model

`Runs.tla` models one job run, the processes that write it, and the `WHERE` clauses those writes
pass through. Model last confirmed against the code at `d6ab717bb`.

```sh
cd apps/strait
everystate -workers auto -config specs/runs/Runs.cfg specs/runs/Runs.tla
```

## Promises

Taken from [run-lifecycle.md](../../docs/architecture/run-lifecycle.md) and the code:

1. Only the 20 moves of `runMoves` happen.
2. A final state is never left except by dead-letter replay.
3. A run whose executor dies is eventually requeued or dead-lettered with reason `crash`.
4. Concurrent complete, fail, cancel and reaper writes on one run never produce two final writes
   or a lost attempt count.

## Configurations

| File | Model | Checks | Result today |
|---|---|---|---|
| `Runs.cfg` | the code | `TypeOK`, `ReasonOnlyOnFailure`, `OneFinalWrite`, `FinalNeverLeft`, `DeadExecutorRecovered` | holds, 3,590,628 distinct states, about 30 s |
| `RunsBroken.cfg` | mutated | `OneFinalWrite`, `FinalNeverLeft` | must fail |
| `RunsFinding*.cfg` | the code | one broken promise each | fail: these are the findings below |
| `RunsFixed.cfg` | the code plus the suggested fixes | every property in the module | holds, 148,153 states |
| `RunsFixedWorkerMode.cfg` | the same, worker mode | safety and recovery | holds, 257,245 states |

`RunsFixed*.cfg` is not a description of the code. It exists to show that the suggested fixes close
every counterexample without opening another one at these bounds.

The Broken mutation removes `NOT EXISTS (SELECT 1 FROM job_run_terminal_state ...)` from
`appendRunTerminalStateQuery` and turns `ON CONFLICT DO NOTHING` into `DO UPDATE`. Counterexample:
a cancel reads `queued`, the run is claimed and completes, and the cancel then overwrites
`completed` with `canceled`.

## Bounds

One run; `max_attempts` 2 (3 for `RunsFindingAttemptGoesBack.cfg`); 3 claims; 1 executor that goes
silent or dies (2 in the attempt-goes-back case); 1 dead-letter replay; 1 pause; 1 cancel request.
Time is not numeric: a retry is "due or not", a heartbeat is "fresh or older than
`STALE_THRESHOLD`".

## What each action stands for

Line numbers are at the commit above.

| Action or operator | Code |
|---|---|
| `Moves` | `runMoves`, `internal/domain/run_state.go:31` |
| `ViewStatus`, `CurAtt` | view `job_run_read_state`, `migrations/000004_runs.up.sql:1883` |
| `TerminalWhere` | `appendRunTerminalStateQuery`, `internal/store/runs.go:1510` (`WHERE` at 1551) |
| `ExpiryWhere` | `appendRunTerminalState`, the pre-step for `expired`, `internal/store/runs.go:1407` |
| `RequeueWhere` | `requeueActiveClaimRunState`, `internal/store/runs.go:1252`; plain `UPDATE`, `runs.go:1188` |
| `HoldWhere` | plain `UPDATE ... WHERE status = 'running'`, `internal/store/runs.go:1198` |
| `WriteFinal` | the insert plus trigger `cleanup_terminal_run_ephemeral_queue`, `migrations/000004_runs.up.sql:87` |
| answer `nil` when already there | `UpdateRunStatus`, `internal/store/runs.go:1044` |
| `Claim` | `claimRunsUnconstrained`, `internal/queue/pgque_claim.go:171`; `strait_run_retry_blocked`, `migrations/000004_runs.up.sql:1865` |
| `PromoteDue` | `promoteDueRunsInTx`, `internal/queue/pgque_ready.go:571` |
| `RetryComesDue`, `PromoteRetry` | `promoteReadyRetriesInTx`, `internal/queue/pgque_ready.go:679` |
| `Succeed` | `handleSuccessWithStats`, `internal/worker/executor_handlers.go:18`; `completeRunWithWebhook`, `executor_completion.go:21` (calls `UpdateRunStatus`, no attempt) |
| `FailLast` | `handleFailure`, `internal/worker/executor_failure.go:15`; `handleTimeout`, `executor_timeout.go:15` |
| `FailRetry` | `ScheduleRetry`, `internal/worker/executor_retry.go:43` |
| `RequeueRetry` | `UpdateRunStatus(running, queued)`, `internal/worker/executor_retry.go:49` |
| `SdkComplete`, `SdkFail` | `handleSDKComplete`, `handleSDKFail`, `internal/api/sdk_terminal.go:66,136`; `UpdateRunStatusForActiveRun`, `internal/store/runs.go:1953` |
| `Flush` | `HeartbeatManager.flush`, `internal/worker/heartbeat.go:78`; `BatchUpsertHeartbeatSideTable`, `internal/store/heartbeat_side_table.go:30` |
| `Age`, `Silence`, `Die`, `Recover` | environment: time, GC pauses, partitions, crashes |
| `ReaperList` | `ListStaleRuns`, `internal/store/runs.go:2128` |
| `ReaperDecide`, `ReaperRequeue` | `retryStaleRun`, `internal/scheduler/reaper.go:1080` |
| `ReaperCrash` | `crashStaleRun`, `internal/scheduler/reaper.go:1135` |
| `ExpireList`, `ExpireWrite` | `reapExpired`, `internal/scheduler/reaper.go:1172`; `ListExpiredRuns`, `internal/store/runs.go:2218` |
| `CancelRead`, `CancelWrite` | `handleCancelRun`, `internal/api/runs.go:153` |
| `Replay` | `ReplayDeadLetterRun`, `internal/store/dlq.go:312`; `reactivateRunTerminalState`, `runs.go:1452` |
| `WorkflowPause` | `MarkJobRunsPausedByWorkflowRun`, `internal/store/runs.go:2694` |
| `WorkflowResume` | `requeuePausedJobRunsInTx`, `internal/queue/pgque_ready.go:795` |
| `RunResume` | `handleResumeRun`, `internal/api/runs.go:915` |
| `RunPause` (fixed model only) | `handlePauseRun`, `internal/api/runs.go:874`; `internal/api/sdk_wait_event.go:79`; `sdk_terminal.go:262` |
| `AssignTask` | `CreateWorkerTask`, `internal/api/grpc/dispatch.go:351` |
| `SweepRecover` | `RecoverStaleWorkerTasksExceptRefs`, `internal/store/workers.go:221` |
| `GcClaim` | `DeleteInactiveActiveClaims`, `internal/store/active_claims.go:14` |

## Findings

None of these was reproduced against PostgreSQL; each comes from the model and a reading of the SQL.

### 1. A resumed workflow run cannot be retried, canceled or expired

`RunsFindingDeadLetterWithAttemptsLeft.cfg`, `RunsFindingCancelRefused.cfg`.

`requeuePausedJobRunsInTx` bumps `ready_generation` and adds a `paused_resume` ready event but
leaves `job_run_state.status = 'paused'` (`internal/queue/pgque_ready.go:795`). The view shows the
run as `queued`, then `running` once claimed. `requeueActiveClaimRunState` only accepts stored
`queued` or `scheduled` (`internal/store/runs.go:1310`).

Story: a workflow is paused and resumed; the step's run is claimed and its call fails. The executor
writes a retry row and `UpdateRunStatus(running, queued)` returns `ErrRunConflict`. The run stays
`running`. After `STALE_THRESHOLD` the reaper's requeue conflicts too, so `retryStaleRun` takes the
"cannot be requeued" branch (`internal/scheduler/reaper.go:1118`) and dead-letters it with reason
`crash`, with attempts left. Before any claim, `POST /cancel` reads `queued` and answers 409.

Fix: set `status = 'queued'` in `requeuePausedJobRunsInTx`, as `store.RequeuePausedJobRuns` does.

### 2. A claimed run cannot be paused or wait for an event

`RunsFindingPauseRefused.cfg` (two states: claim, and the guard already fails).

A claim does not rewrite `job_run_state.status`, but `running -> paused` and `running -> waiting`
fall to the plain `UPDATE ... WHERE status = 'running'` (`internal/store/runs.go:1198`). Nothing
but `waiting -> running` stores `running`. So `POST /v1/runs/{id}/pause` answers 409, SDK
`wait-for-event` answers 500, and `spawn` with `await_completion` fails for every queue-claimed run.

Fix: give these two moves a claim-aware statement like `requeueActiveClaimRunState`, releasing the
claim by bumping `ready_generation`.

### 3. Executor and reaper writes are not fenced on the claim they hold

`RunsFindingStaleExecutorWrite.cfg`, `RunsFindingTwoFinalAcks.cfg`,
`RunsFindingLostAttempt.cfg`, `RunsFindingAttemptGoesBack.cfg`.

Only the SDK passes an attempt (`UpdateRunStatusForActiveRun`). The executor
(`executor_completion.go:39`, `executor_retry.go:49`) and the reaper (`reaper.go:1117`) call
`UpdateRunStatus`.

Story: attempt 1 stops heartbeating for over a minute while its HTTP call is open. The reaper
requeues; attempt 2 is claimed. Then attempt 1's call returns:

- success: the run is recorded `completed` as attempt 2 with attempt 1's result, while attempt 2
  is still calling. When attempt 2 also succeeds, `UpdateRunStatus` answers `nil` ("already in
  target state"), so both executors enqueue webhooks and fire completion triggers.
- failure: `RequeueRetry` releases attempt 2's claim and writes `attempt = 2` again. The run is
  executed twice as attempt 2 and one execution is never counted.
- with three attempts, attempt 1's `ScheduleRetry` becomes the newest retry row and
  `promoteReadyRetriesInTx` hands out an older attempt number.

Fix: carry the claimed `ready_generation` with the run and require it in every executor and reaper
write, including the "already in target state" answer. An attempt number alone is not enough,
because pause and resume reuse it. Write the retry row in the same transaction as the status move,
so a refused move leaves no row behind.

### 4. The reaper can take a healthy new attempt

`RunsFindingFreshClaimReaped.cfg`.

`ListStaleRuns` compares `COALESCE(hb.last_hb, rs.heartbeat_at, rs.started_at)`
(`internal/store/runs.go:2155`). Heartbeat rows are per run and are not cleared on requeue.

Story: attempt 1 flushes a heartbeat and fails; more than `STALE_THRESHOLD` later attempt 2 is
claimed (a long backoff, or a busy queue). Until attempt 2's first flush, up to
`HEARTBEAT_INTERVAL`, the newest heartbeat is attempt 1's, so a reaper pass lists a run that was
claimed seconds ago and spends another attempt.

Fix: use `GREATEST(hb.last_hb, rs.started_at)`.

### 5. A due delayed run that nobody claims never expires

`RunsFindingExpiryRefused.cfg` (two states).

`promoteDueRunsInTx` leaves the stored status `scheduled`; the view says `queued`. The expiry
pre-step requires `s.status = $2` with the status read from the view
(`internal/store/runs.go:1426`), so `reapExpired` logs "failed to expire run" on every pass. The
same holds for a `paused_resume` run.

Fix: let the expiry pre-step accept the same view overlays as `appendRunTerminalStateQuery`.

### 6. Resuming a run that still has its claim shows `paused -> running`

`RunsFindingResumeIllegalMove.cfg`.

`MarkJobRunsPausedByWorkflowRun` keeps `ready_generation`, so the claim row survives the pause.
`POST /v1/runs/{id}/resume` writes `paused -> queued` without bumping the generation
(`internal/api/runs.go:925`), so the view finds a claim and reports `running`. No executor owns it;
it waits for the reaper, which spends an attempt (or dead-letters the last one as `crash`).

Fix: bump `ready_generation` on `paused -> queued`.

### 7. A replayed dead letter can start above attempt 1

`RunsFindingReplayKeepsRetry.cfg`.

A claim does not clear the pending `job_retries` row, and neither does replay. If the ready-run
reconciler emits a retried run before the delayed poller promotes it (two separate loops), the row
stays pending. After the run is dead-lettered and replayed, `promoteReadyRetriesInTx` consumes it
and the run restarts at that old attempt number. Finding 1 leaves such a row every time.

Fix: clear pending retries inside the replay transaction.

### 8. A worker-mode run can stay `running` forever

`RunsFindingWorkerModeOrphan.cfg`.

`ListStaleRuns` skips `execution_mode = 'worker'` (`internal/store/runs.go:2153`) and the gRPC
sweep only recovers runs that have a `worker_tasks` row. An engine that dies after the claim and
before `CreateWorkerTask` leaves a claim nothing ever releases.

Fix: let the reaper take stale worker-mode runs that have no open worker task.

## Left out

- The `waiting` state and its four moves: unreachable today (finding 2). Event timeouts and child
  runs go with it.
- Snooze, restart, force-disconnect, bulk cancel, workflow cancel, the dead-letter cap, poison pill,
  non-retryable failures and `system_error`.
- Concurrency limits, priorities and the PgQue event log. `Claim` is enabled whenever the claim
  SQL would accept the run, assuming some loop eventually emits its ready event.
- gRPC task results, reconnect reconciliation and the worker-mode dispatcher beyond
  `CreateWorkerTask` and the sweep.
- Transaction isolation inside one statement or transaction: each is one atomic step. Webhook
  delivery, workflow callbacks and billing are not modelled; `acks` stands for "the caller was told
  it ended the run".
- The SDK handler's read before its write is folded into the write, whose guard decides.
