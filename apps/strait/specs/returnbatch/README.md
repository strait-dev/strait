# Returned batch

A model of the ready events behind a job at its concurrency limit: reading a PgQue batch,
returning every event of a batch that yields no claim in one statement, finishing the batch,
redelivery, the dead letter table, and the ready-run reconciler.

## Promise

A finished batch loses no ready event unless returning it failed, reading a batch again does not
multiply its events, and every run is claimed in the end.

## Run it

From `apps/strait`:

```sh
npx everystate -workers auto specs/returnbatch/ReturnBatch.tla    # passes
npx everystate -workers auto -config specs/returnbatch/ReturnBatchBroken.cfg specs/returnbatch/ReturnBatch.tla             # acks before returning: must fail on NoEventDropped
npx everystate -workers auto -config specs/returnbatch/ReturnBatchBrokenDuplicate.cfg specs/returnbatch/ReturnBatch.tla    # returns an event twice: must fail on OneRetryRow
```

## What each action stands for

| Action | Code |
|---|---|
| `Read` | `PgQueQueue.reserveFromActiveBatch` (`internal/queue/pgque_dequeue.go`): an unfinished batch is read again; events of runs that moved on are stale. |
| `Claim` | `PgQueQueue.claimBatch` (`internal/queue/pgque_claim.go`) taking the free slot; the batch keeps its other events. |
| `Return` | `PgQueQueue.nackReserved`: `pgque.nack_many` (migration `000001_extensions_pgque`), one statement, which skips an event already in `retry_queue`. |
| `ReturnFails` | the same statement failing: `nackReserved` logs it and the batch is still finished. |
| `Ack` | `PgQueQueue.finishBatchReservation`: `finish_batch`, after the return. |
| `Redeliver` | `PgQueQueue.redeliverDelayedEvents` (`internal/queue/pgque_runtime.go`): `maint_retry_events`. |
| `Release` | a run ending and freeing the job's slot. |
| `Reconcile` | `PgQueQueue.ReconcileReadyRuns` (`internal/queue/pgque_ready.go`). |
| `Crash` | a consumer process dying with a batch in hand. |

## Bounds

`ReturnBatch.cfg`: 3 runs, one consumer, a concurrency limit of 1, 2 redeliveries, 2 faults
(186,484 distinct states).

## What it leaves out

Claims and their fencing, which [claim](../claim/README.md) covers. Ticks, so an event is
readable as soon as it is queued. How a ready event is first sent.
