# Ready events behind a limit

A model of the ready events of a job with a concurrency limit: reading a PgQue batch, taking it
slice by slice, claiming what the limit admits, parking the runs the job cannot take, returning
what was merely not picked, finishing the batch, releasing parked runs when room appears, and the ready-run
reconciler.

## Promise

A finished batch loses no ready event unless returning it failed, the job never runs over its
limits, releases never put two runs in one slot, and every run ends: no run stays parked, or
queued without an event, forever.

## Run it

From `apps/strait`:

```sh
npx everystate -workers auto specs/returnbatch/ReturnBatch.tla                                                  # passes
npx everystate -workers auto -config specs/returnbatch/ReturnBatchKeys.cfg specs/returnbatch/ReturnBatch.tla    # passes
npx everystate -workers auto -config specs/returnbatch/ReturnBatchCancel.cfg specs/returnbatch/ReturnBatch.tla  # passes
```

Each of these must fail:

| Configuration | What it takes away | Fails on |
|---|---|---|
| `ReturnBatchBroken.cfg` | making room releases nothing: a parked run is never released | `EveryRunEnds` |
| `ReturnBatchBrokenUnlockedPark.cfg` | parking under the lock a release takes | `EveryRunEnds` |
| `ReturnBatchBrokenDoubleRelease.cfg` | counting released runs not yet claimed: two runs released into one slot | `NoDoubleRelease` |
| `ReturnBatchBrokenNoSweep.cfg` | the reconciler's release, with a released run canceled | `EveryRunEnds` |
| `ReturnBatchBrokenAckFirst.cfg` | returning a batch before finishing it | `NoEventDropped` |
| `ReturnBatchBrokenDuplicate.cfg` | skipping events already returned | `OneRetryRow` |

## What each action stands for

| Action | Code |
|---|---|
| `Read` | `PgQueQueue.reserveFromActiveBatch` (`internal/queue/pgque_batch.go`): a batch is received when none is unfinished, and a claim takes a slice of the events it has left. Only the process knows which are `left`, so after a crash the next one has the whole batch. |
| `ClaimSome`, `ClaimNone` | `PgQueQueue.claimBatch` (`internal/queue/pgque_claim.go`): the claim transaction, which takes what it asked for and the limit admits, or nothing. An event whose run is neither claimed nor waiting is done with. |
| `Park`, `ParkFails` | `PgQueQueue.parkBlocked`: a second transaction, sent only when a run of a limited or stopped job stayed queued, that takes the job's claim lock and park lock and parks into `run_parked`; or that transaction failing, which is logged and counted. `GiveBack` is `PgQueQueue.claimReservation` (`internal/queue/pgque_dequeue.go`): a claim that took a run, or met an event that is done with, keeps the rest of its slice in the batch, and one that did neither returns it. |
| `Return`, `ReturnFails` | `PgQueQueue.nackReserved`: `pgque.nack_many` (migration `000001_extensions_pgque`), or that statement failing, which is logged. |
| `Ack` | `PgQueQueue.finishBatchReservation`: `finish_batch`, when no event is left and no claim holds a slice. |
| `Redeliver` | `PgQueQueue.redeliverDelayedEvents` (`internal/queue/pgque_runtime.go`): `maint_retry_events`. |
| `Finish` | any move out of `running`, with the trigger on `run_slots` calling `queue_release_parked` (migration `000025_parked_runs`) in the same transaction. |
| `RaiseLimit`, `Resume` | a job update that raises or removes a limit, resumes or enables: the trigger on `jobs` calling `queue_release_parked`. |
| `Pause`, `Cancel` | pausing a job; canceling or expiring a queued run. Neither frees a slot. |
| `SweepParked` | `PgQueQueue.ReleaseParkedRuns`, run by the ready-run reconciler. |
| `Reconcile` | `PgQueQueue.ReconcileReadyRuns` (`internal/queue/pgque_ready.go`), which skips parked runs and paused jobs. |
| `Crash` | a consumer process dying with a batch in hand. |

## Checked against the code

`TestConform_ReturnBatch` (`internal/queue/returnbatch_conform_integration_test.go`) records the real code on
PostgreSQL and has the checker say whether the model allows it, as
[tracelog](../../internal/testutil/tracelog/README.md) describes:

- a slot freed between the claim and the park, then a process that dies before it finishes the batch, and a
  pause that holds the next release back;
- claims of one run that take a batch slice by slice;
- a park that fails and a return that fails;
- events that were not picked: returned, redelivered, dropped as dead letters, and sent by the reconciler;
- a limit for each key and a raised limit;
- a released run that is canceled, whose room the sweep gives away.

Each commit is one line, read from the rows and from the tables of PgQue. `left` and `slice` are in the memory
of a process, so no line names them. A recording where a freed slot releases nothing, and one where a finished
batch lost an event, must be refused.

## Bounds

3 runs, one consumer, 1 redelivery before the dead letter table, 1 fault.
`ReturnBatch.cfg`: limit 1, one pause (775,191 distinct states). `ReturnBatchKeys.cfg`: limit 2
raised once to 3, two runs sharing a key limited to 1 (259,154). `ReturnBatchCancel.cfg`: limit 1,
one pause, one cancel, with the reconciler's release (2,740,026).

## What it leaves out

Other processes and claims that hold slices of the same batch at the same time, the order a slice is taken in,
and runs found ahead of their events. Claims and their fencing, which [claim](../claim/README.md) covers. Ticks, so an event is
readable as soon as it is queued. How a ready event is first sent. The 20 second age after which
a released run stops taking up room: the model's released runs keep it until claimed or parked
again. The order runs are released in, which the integration tests cover.

A release does not see a claim that has not committed, so it can release a run into a slot that
claim is taking. The released run is parked again. The model's claim is one step, so it does not
show this.

## Run moves

`RunMovesLegal` checks every step of the run state against the move table of `internal/domain`, taken from [RunFSM](../common/README.md). `status` takes `queued`, `running` and `canceled` as they are and `done` for `completed`, `failed` or `dead_letter`.
