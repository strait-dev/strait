# Run claim

A model of the runs of one job: their ready events, the engine processes that claim them, their
heartbeats, the lost-worker reapers, and the retry release.

## Promise

A queued run is held by at most one claim at a time, a superseded claim can write nothing, a
slot exists exactly while the run runs, the job's concurrency limit holds even when a holder
stalls, an attempt is spent once and only when its heartbeat stopped, and every run ends even
when processes are killed.

## Leases

No lease expiry is stored. A heartbeat writes `run_attempts.heartbeat_at` and nothing else, which
keeps it a HOT update. A claim writes `run_attempts.lease_duration` once, and the lease is over
when `heartbeat_at + lease_duration` has passed. A slot row has no lease: the limit counts every
slot, and only a move of the run out of `running` removes one.

## Run it

From `apps/strait`:

```sh
everystate -workers auto specs/claim/Claim.tla                                                  # passes
everystate -workers auto -config specs/claim/ClaimSlots.cfg specs/claim/Claim.tla               # passes
everystate -workers auto -config specs/claim/ClaimCancel.cfg specs/claim/Claim.tla              # passes
everystate -workers auto -config specs/claim/ClaimLostAck.cfg specs/claim/Claim.tla             # passes
everystate -workers auto -config specs/claim/ClaimBroken.cfg specs/claim/Claim.tla              # fails on OneHolder
everystate -workers auto -config specs/claim/ClaimBrokenLeaseFromClaim.cfg specs/claim/Claim.tla # fails on AttemptCountedOnce
everystate -workers auto -config specs/claim/ClaimBrokenSlotLease.cfg specs/claim/Claim.tla     # fails on LimitHeld
everystate -workers auto -config specs/claim/ClaimBrokenLateSlot.cfg specs/claim/Claim.tla      # fails on SlotMatchesState
```

## What each action stands for

| Action | Code |
|---|---|
| `Receive` | `PgQueQueue.reserveFromActiveBatch` (`internal/queue/pgque_batch.go`): a PgQue batch is redelivered until it is finished. |
| `ClaimRun` | `PgQueQueue.claimBatch` (`internal/queue/pgque_claim.go`): the advisory lock of a limited job, then one `UPDATE runs ... WHERE state = 'queued' AND ready_generation = ...` that counts `run_slots` and also writes the attempt and the slot. A run over the limit is parked (`PgQueQueue.parkBlocked`), and its event is sent again when there is room. |
| `Ack` | `PgQueQueue.finishBatchReservation` (`internal/queue/pgque_batch.go`): `finish_batch` in its own transaction, after the claim of every slice committed. |
| `LoseAck` | a crash of the database that takes back an ack, which commits without waiting for the disk (`pgQueAsyncCommit`, `internal/queue/pgque_client.go`): the batch is active again. In the database only an ack with no durable commit after it can be lost; the model lets any ack be lost at any time. |
| `Heartbeat` | `Queries.UpdateHeartbeat` and `BatchUpdateHeartbeat` (`internal/store/run_moves.go`): `SET heartbeat_at = now()` on the open attempt of the caller's claim. |
| `Complete`, `Fail` | the holder's completion writes (`internal/worker`, `Queries.UpdateRunStatus`): `WHERE state = 'running' AND ready_generation = <claim generation>`. The same statement deletes the slot. |
| `PauseResume` | pipeline pause and resume (`Queries.MarkJobRunsPausedByPipelineRun`, `PgQueQueue.RequeuePausedJobRuns`): running to paused to queued. Each of the two moves ends the claim the run had, so the generation goes up by two. |
| `ReapScan` | `Queries.ListStaleRuns` (`internal/store/runs.go`): open attempts of running runs whose `heartbeat_at` is older than the reaper's threshold or than the attempt's `lease_duration`. |
| `ReapWrite` | the lost-worker reaper's move (`internal/scheduler/reaper.go`): checks the claim generation again, and that `heartbeat_at` is the one the scan read (`store.WithRunSilentSince`). |
| `ReleaseRetry` | `PgQueQueue.ActivateDueRuns` (`internal/queue/pgque_ready.go`): clears `next_retry_at` and sends the ready event in one transaction. |
| `CancelBegin`, `CancelMove` | a move that names no claim (`moveRunsSQL`, a `moveRun` or a batch move without a fence, the lost-worker requeue in `internal/store`), as two steps: its snapshot, and the rest of the statement once it holds the run's row lock. Its slot delete reads the snapshot and `release_late_claims` reads `run_slots` afresh. |
| `Tick`, `Stall`, `Crash` | the environment: time passing, a paused or partitioned process, and a killed one. |

## What the guards are for

Each constant turns one guard off. Every one fails the check when set to `FALSE`:

| Constant | Without the guard |
|---|---|
| `ClaimChecksState` | two workers hold the run (`OneHolder`). |
| `FenceByGeneration` | fencing on the attempt number lets a paused and resumed run be written by its old holder, whose attempt number is unchanged (`OneHolder`). |
| `AckAfterClaim` | a crash between read and claim loses the ready event (`EventuallyFinal`). |
| `ReaperRechecks` | two reapers spend the same attempt twice (`AttemptCountedOnce`). |
| `LeaseFromHeartbeat` | a lease measured from the claim takes the attempt of a worker that is still beating (`AttemptCountedOnce`). |
| `CountEverySlot` | a limit that skips the slot of a lapsed lease admits a second run while the first still runs (`LimitHeld`). |

`LateReleaseBySeen` is the other way round and fails when set to `TRUE`: a cancel that waited while its
run was requeued and claimed again takes the slot its snapshot shows for the one to free, and the
slot of the new claim outlives the run (`SlotMatchesState`).

## Checked against the code

`TestConform_Claim` (`internal/queue/claim_conform_integration_test.go`) records the real code on PostgreSQL and
has the checker say whether the model allows it, as [tracelog](../../internal/testutil/tracelog/README.md)
describes:

- two processes that read one event, where the winner dies before it finishes the batch, then two reapers that
  find the same lost claim, the retry, a kill between a read and a claim, and the dead letter;
- a pause and resume under a holder, whose late heartbeat and completion are refused, and a heartbeat that
  arrives between the scan and the write of the reaper;
- a cancel that waits while its run is requeued and claimed again;
- two processes that claim at the same time for a job with one slot.

Each commit is one line, read from the rows and from the tables of PgQue. A lease lapses because the test makes
the heartbeat older. A recording with the slot left behind, and one where the old holder completes the run, must
be refused.

## Bounds

`Claim.cfg`: 1 run, 2 workers, 2 reapers, 2 attempts, 1 pause, 2 crashes, 1 stall, no binding
limit (333,774 distinct states).

`ClaimSlots.cfg`: 2 runs under a limit of 1, 2 workers, 1 reaper, 2 attempts, no pause, 1 crash,
1 stall (389,591 distinct states).

`ClaimCancel.cfg`: the same with 1 cancel and no stall (473,044 distinct states).

## Left out

- The open attempt of a claim. A cancel reads it from its snapshot and frees a later one with the same
  function and the same rule as the slot.
- A run over the limit is parked: its event is finished and sent again when there is room, which
  [returnbatch](../returnbatch/README.md) models. Here the event stays in `log`, and the model only
  lets a consumer read an event it can act on. The limit can still be taken between its read and its
  claim.
- A lost tick and a lost receive of an empty batch, which commit like the ack. Neither held an event: the next tick
  makes the batch again. The receive that hands out a batch is durable, because the ids of batches come from a sequence and
  one given twice would let an ack close a batch nobody read. The model has no such ids: its `Ack` names the event.
- Per-key concurrency limits count the same slot rows with one more column.
- The reaper's age threshold and the attempt's `lease_duration` are one `Lease`: both come from
  `STALE_THRESHOLD`.

## Run moves

`RunMovesLegal` checks every step of the run state against the move table of `internal/domain`, taken from [RunFSM](../common/README.md). The model's `state` takes the real run states. `PauseResume` is running to paused to queued taken as one step (running to queued is an edge on its own).
