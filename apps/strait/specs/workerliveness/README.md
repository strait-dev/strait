# Worker liveness

One worker, the batched write of its stream lease, the cleanup of its closed stream, and the sweep of
lost workers that another gateway node runs. The worker may connect again before the node saw its stream
end. Each stream has a registration and the row names one of them. The write of a new one may fail, lose
its answer, or land after that of a newer stream. The clock of the node may be behind or ahead of the
database clock, which judges every lease.

```sh
cd apps/strait
everystate -config specs/workerliveness/WorkerLiveness.cfg specs/workerliveness/WorkerLiveness.tla
```

## Promises

1. A run of a connected worker whose node is up is never swept: while it sends heartbeats its lease is
   renewed, whichever of its registrations the row names.
2. The stored lease never outlives the last heartbeat by more than the lease, so batching the
   writes never makes a lost worker take longer to notice than writing on every heartbeat did. Both
   hold however wrong the clock of the node is.
3. A worker whose closed stream was cleaned up stays offline.
4. A registration with another API key cannot take the id of a connected worker, and can take that of a
   worker whose closed stream was cleaned up, whatever is left of its lease.

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `WorkerLiveness.cfg` | the code | holds, 276,240 distinct states |
| `WorkerLivenessBroken.cfg` | the lease counts from the flush, not from the heartbeat | breaks promise 2 |
| `WorkerLivenessBrokenFlushAfterOffline.cfg` | the cleanup does not wait for a flush that already read the stream | breaks promise 3: the flush marks the closed worker active again |
| `WorkerLivenessBrokenOneStatement.cfg` | every flush fails, as when the database refuses a value in the row of another worker and the rows of all are one statement | breaks promise 1 for a worker that did nothing wrong |
| `WorkerLivenessBrokenOneName.cfg` | a flush writes only a row that names the last registration whose write was answered | breaks promise 1: the write of a reconnect is stored and its answer lost, so no flush matches the row |
| `WorkerLivenessBrokenSlowClock.cfg` | the end of the lease is a time of the node's clock, which is behind | breaks promise 1 |
| `WorkerLivenessBrokenFastClock.cfg` | the same, with a clock that is ahead | breaks promise 2 |
| `WorkerLivenessBrokenOfflineHoldsId.cfg` | a registration reads only the lease of the row | breaks promise 4: a clean disconnect leaves the lease in the future, so a rotated key waits for its end |
| `WorkerLivenessBrokenSlowFlush.cfg` | the flush interval is as long as the lease | breaks promise 1 |

Bounds: a lease of 3 ticks, a heartbeat every tick, one failed flush, 8 ticks, two
reconnects in the passing configuration and one in the others. The code's values
are a lease of three times `WORKER_HEARTBEAT_TIMEOUT` (90 s), a heartbeat about every 10 s and a
flush every 2 s, so the lease is far longer than a heartbeat gap plus two flush intervals, which
is what promise 1 needs.

## What each action stands for

| Action | Code, `internal/workers` unless said |
|---|---|
| `Heartbeat` | `handleHeartbeat`, which only records the time |
| `LeaseFrom` | `LeaseLeft` of `store.WorkerLiveness` and `StreamLease` of `domain.Worker`: the node sends how much of the lease is left, and the statement adds it to the `now()` of the database |
| `FlushRead`, `FlushWrite`, `FlushFail` | `workerLiveness.flush`; `store.FlushWorkerLiveness`. A statement the database refuses for one value is split by `workerLiveness.writeRows` until only the row with the value fails, so a worker meets `FlushFail` for an outage only |
| `Names` | `names` of `ConnectedWorker`, once `rowNamed` says that the row names one of them |
| `Reconnect` | `Register` of the registry, which hands the names of the old stream to the new one |
| `RowWrite`, `RowWriteFails` | `store.RegisterWorker` for `dbUpsertWorker` and `restoreRow`, then `stored` of the registry if it was answered |
| `Disconnect`, `Cleanup` | `cleanupRegistration`, `finalizeDisconnect` |
| `IdIsFree` | the condition of the `ON CONFLICT` update of `store.RegisterWorker`. The model leaves out that an open task keeps the id too |
| `Sweep` | `sweepOnce`: `RecoverStaleWorkerTasksExceptRefs`, `EvictStaleWorkersExceptRefs` |

## What it leaves out

- The time between the read of a flush and its statement, at most the few seconds its timeouts allow, which the
  stored lease is longer by; and a step of the node's clock between a heartbeat and the flush that records it, which
  bends that one flush.
- `last_seen_at`. The sweep also requires it to be older than `WORKER_HEARTBEAT_TIMEOUT`, which
  only delays the sweep. A flush refreshes it every `WORKER_DB_SYNC_INTERVAL`, as before.
- A silent but connected stream. The gateway closes it from the heartbeat time it holds in memory,
  which batching does not change.
- Connection reservations in Redis, modelled in [connlease](../connlease/README.md).
- The row of a stream that is not a predecessor of this one in the process: the process before was killed, or
  the end of the stream was not stored. If the write of the new registration fails as well, the flush renews the
  lease, but the end of the stream does not know the row. The worker then shows as active until its lease ends,
  and its calls go back after `lostStreamGrace`. It matters only where a process dispatches to its workers itself,
  because a gateway refuses a registration it could not store.
- A row write that the database finishes after its stream has ended and the worker has connected again. The new
  stream does not know that name.
- The limit of `keptRegistrations` names.
- A worker that reconnects to another node, and a node that dies while it waits for a result.
  `requeueLostWorkerRunsSQL` and the run claim are modelled in [runs](../runs/README.md), where the
  sweep recovers the open task of a dead engine whether or not its worker is connected.
