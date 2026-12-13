# Worker liveness

One worker stream, the batched write of its stream lease, the cleanup of a closed stream, and the
sweep of lost workers that another gateway node runs.

```sh
cd apps/strait
everystate -config specs/workerliveness/WorkerLiveness.cfg specs/workerliveness/WorkerLiveness.tla
```

## Promises

1. A run of a connected worker whose node is up is never swept.
2. The stored lease never outlives the last heartbeat by more than the lease, so batching the
   writes never makes a lost worker take longer to notice than writing on every heartbeat did.
3. A worker whose closed stream was cleaned up stays offline.

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `WorkerLiveness.cfg` | the code | holds, 3,484 distinct states |
| `WorkerLivenessBroken.cfg` | the lease counts from the flush, not from the heartbeat | breaks promise 2 |
| `WorkerLivenessBrokenFlushAfterOffline.cfg` | the cleanup does not wait for a flush that already read the stream | breaks promise 3: the flush marks the closed worker active again |
| `WorkerLivenessBrokenOneStatement.cfg` | every flush fails, as when the database refuses a value in the row of another worker and the rows of all are one statement | breaks promise 1 for a worker that did nothing wrong |
| `WorkerLivenessBrokenSlowFlush.cfg` | the flush interval is as long as the lease | breaks promise 1 |

Bounds: a lease of 3 ticks, a heartbeat every tick, one failed flush, 8 ticks. The code's values
are a lease of three times `WORKER_HEARTBEAT_TIMEOUT` (90 s), a heartbeat about every 10 s and a
flush every 2 s, so the lease is far longer than a heartbeat gap plus two flush intervals, which
is what promise 1 needs.

## What each action stands for

| Action | Code, `internal/workers` unless said |
|---|---|
| `Heartbeat` | `handleHeartbeat`, which only records the time |
| `FlushRead`, `FlushWrite`, `FlushFail` | `workerLiveness.flush`; `store.FlushWorkerLiveness`. A statement the database refuses for one value is split by `workerLiveness.writeRows` until only the row with the value fails, so a worker meets `FlushFail` for an outage only |
| `Disconnect`, `Cleanup` | `cleanupRegistration`, `finalizeDisconnect` |
| `Sweep` | `sweepOnce`: `RecoverStaleWorkerTasksExceptRefs`, `EvictStaleWorkersExceptRefs` |

## What it leaves out

- `last_seen_at`. The sweep also requires it to be older than `WORKER_HEARTBEAT_TIMEOUT`, which
  only delays the sweep. A flush refreshes it every `WORKER_DB_SYNC_INTERVAL`, as before.
- A silent but connected stream. The gateway closes it from the heartbeat time it holds in memory,
  which batching does not change.
- Connection reservations in Redis, modelled in [connlease](../connlease/README.md).
- A worker that reconnects to another node, and a node that dies while it waits for a result.
  `requeueLostWorkerRunsSQL` and the run claim are modelled in [runs](../runs/README.md), where the
  sweep recovers the open task of a dead engine whether or not its worker is connected.
