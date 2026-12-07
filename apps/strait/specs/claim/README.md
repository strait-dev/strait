# Run claim

A model of one run: its ready events, the engine processes that claim it, their heartbeats,
the lost-worker reapers, and the retry release.

## Promise

A queued run is held by at most one claim at a time, a superseded claim can write nothing, a
slot exists exactly while the run runs, an attempt is spent once, and every run ends even when
processes are killed.

## Run it

From `apps/strait`:

```sh
npx everystate -workers auto specs/claim/Claim.tla                                              # passes
npx everystate -workers auto -config specs/claim/ClaimBroken.cfg specs/claim/Claim.tla          # must fail on OneHolder
```

## What each action stands for

| Action | Code |
|---|---|
| `Receive` | `PgQueQueue.reserveFromActiveBatch` (`internal/queue/pgque_dequeue.go`): a PgQue batch is redelivered until it is finished. |
| `ClaimRun` | `PgQueQueue.claimBatch` (`internal/queue/pgque_claim.go`): one `UPDATE runs ... WHERE state = 'queued' AND ready_generation = ...` that also writes the attempt and the slot. |
| `Ack` | `PgQueQueue.finishBatchReservation` (`internal/queue/pgque_dequeue.go`): `finish_batch` in its own transaction, after the claim committed. |
| `Heartbeat` | `Queries.UpdateHeartbeat` (`internal/store`): extends the lease of the open attempt. |
| `Complete`, `Fail` | the holder's completion writes (`internal/worker`, `Queries.UpdateRunStatus`): `WHERE state = 'running' AND ready_generation = <claim generation>`. |
| `PauseResume` | workflow pause and resume: running to paused to queued with a new generation. |
| `ReapScan`, `ReapWrite` | the lost-worker reaper (`internal/scheduler/reaper.go`): scan for lapsed leases and old heartbeats, then one write that checks the generation again and that no heartbeat arrived since the scan. |
| `ReleaseRetry` | `PgQueQueue.ActivateDueRuns` (`internal/queue/pgque_ready.go`): clears `next_retry_at` and sends the ready event in one transaction. |
| `Crash`, `Stall`, `LapseDead` | the environment: a killed process, a paused or partitioned one, and a lease running out. |

## What the guards are for

Each constant turns one guard off. All four fail the check when set to `FALSE`:

| Constant | Without the guard |
|---|---|
| `ClaimChecksState` | two workers hold the run (`OneHolder`). |
| `FenceByGeneration` | fencing on the attempt number lets a paused and resumed run be written by its old holder, whose attempt number is unchanged (`OneHolder`). |
| `AckAfterClaim` | a crash between read and claim loses the ready event (`EventuallyFinal`). |
| `ReaperRechecks` | two reapers spend the same attempt twice (`AttemptCountedOnce`). |

## Bounds

`Claim.cfg`: 2 workers, 2 reapers, 2 attempts, 1 pause, 2 crashes, 1 stall (209,488 distinct
states). The model has one run, so it says nothing about per-job concurrency limits, which are
serialized by an advisory lock on the job.
