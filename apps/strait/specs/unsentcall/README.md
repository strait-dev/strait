# Unsent calls

A run whose call reached no worker. The executor moves it to `waiting`, which costs no attempt. What kept
the call from a worker is often a database that is away, so the executor tries the move again for a
bounded time, and the heartbeat of the run goes on meanwhile. If it gives up, the reaper finds the run
silent and spends an attempt on it. The model has one run, the executor that claimed it, the executors
that claim it later, two outages of any length, one move whose answer is lost, a user's cancel, and a
kill or the end of the drain budget at any point. A tick is one heartbeat interval.

The unsent call may leave an open task row behind: the row commits, its answer is lost, and the database is
away when the dispatch closes it. The run then waits on the same attempt, so the row and the next claim of
the run agree on the attempt, and only the claim tells them apart.

## What it promises

- `UnsentIsFree`: the call costs no attempt, unless the database was away in every tick of the window or
  for as long as the reaper waits, the process was stopped, or the row it left was given up before the
  executor moved the run: the row does not say that the call was never sent.
- `NeverMovesAnothersRun`: a claim that is over does not move the run, neither by its executor nor when its
  open task is given up.
- `EveryRunEnds`: no run stays `running` for ever, whatever happens to the first executor.
- `RunMovesLegal`: every move is in the table of [common](../common/README.md).

| Configuration | Expected |
|---|---|
| `UnsentCall.cfg` | passes, 25,819 states |
| `UnsentCallBroken.cfg` | violates `UnsentIsFree`: the move is tried once |
| `UnsentCallBrokenNoClaim.cfg` | violates `NeverMovesAnothersRun`: the run is claimed again while the first executor still tries, and the next try moves it, because it does not check the claim |
| `UnsentCallBrokenOldTask.cfg` | violates `NeverMovesAnothersRun`: the run waits, another worker runs it, and then the first worker disconnects. Its open row names the run and the attempt, which is all the statement compares |
| `UnsentCallBrokenKeepsBeating.cfg` | violates `EveryRunEnds`: the executor gives up and its heartbeat goes on, so the reaper never sees a silent run |

## What each action stands for

| Action | Code |
|---|---|
| `Unsent` | `CreateWorkerTask`, whose row stays open when `closeUnansweredTask` fails too; `handleWorkerDispatchError` with `dispatch.ErrCallNotSent` or `dispatch.ErrNoWorkerForJob` (`worker/executor_worker_mode.go`) |
| `TryMoves`, `TryMovesAnswerLost`, `TryRefused`, `TryUnanswered` | one round of `moveUnsent` (`worker/executor_snooze.go`), for `waitUnsent` and for `requeueWorkerModeRun`: `SnoozeRunWithLock` or `UpdateRunStatus` under the claim of `WithRunClaim`, and `AuditWriteUnanswered` of its error |
| `GiveTaskUp` | `requeueLostWorkerRunsSQL` with `openTaskClaim` (`store/workers.go`), for `RequeueOpenWorkerTasks` at the end of a stream and for `RecoverStaleWorkerTasksExceptRefs` in the sweep |
| `GiveUp` | `moveUnsent` at `unsentMoveWindow`; `executeWorkerMode` then calls `Deregister` |
| `Stopped` | a kill, or `endRetries` in `Executor.Drain` |
| `Beat` | `HeartbeatManager` and `BatchUpdateHeartbeat`, which skips a run of a newer claim |
| `Reap` | `Reaper.reapStale` (`scheduler/reaper.go`) after `STALE_THRESHOLD` |
| `Wake`, `Claim`, `Finish` | the run returns to the queue at its wake time and another executor runs it |
| `Cancel` | `handleCancelRun` (`api/runs.go`) |
| `Down`, `Recover`, `Tick` | nothing in the code: the database and the clock |

## What the model leaves out

- The run's attempts: a spent one sends the run back to the queue. With none left the run ends, which is
  why an attempt that was spent for nothing matters.
- The row lock: a try that meets a lock of another transaction is not repeated, except after a try that
  was cut, whose own lock the server may still hold.
- A window of two ticks against a silence of four stands for 10 seconds against the default
  `STALE_THRESHOLD` of 20 with heartbeats each 5. A `STALE_THRESHOLD` of less than the window lets the
  reaper take the run first, at the price of an attempt; the claim still keeps the two apart.
- `requeueWorkerModeRun`, the move back to `queued` when no worker is connected, is tried once.
