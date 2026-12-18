# Batch flush

## Promise

- A flush that begins while the job is paused starts no run until the job is resumed.
- Due batches never take the project past its queued run quota, also beside an API trigger.
- The items of a batch are buffered or in its one run: a refused, failed or killed flush keeps them.
- A batch held by a pause or a limit starts its run once the job runs again and there is room.

## What each action stands for

| Action | Code |
|---|---|
| `List` | `store.ListFlushableBatches`, which leaves paused and disabled jobs out |
| `Begin` | `inFireTx`, `internal/scheduler/fire_limits.go`: a transaction that starts with `store.LockProjectAdmission` |
| `Check` | `runs.CheckJob` on the job read in that transaction, then `checkFireLimits` |
| `Write` | `store.DrainBatchBufferInTx` and the insert of the run, one commit |
| `Abort` | the rollback, on an error or a dead process |
| `ApiBegin`, `ApiCheck`, `ApiWrite` | an API trigger of another job of the project, admitted under the same lock |
| `Claim` | a queued run is claimed, which makes room |
| `Pause`, `Resume` | `store.PauseJob`, `store.ResumeJob` |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/batch-flush
everystate BatchFlush.tla                                              # exit 0
everystate -config BatchFlushBroken.cfg BatchFlush.tla                 # exit 12, NoRunAfterPause
everystate -config BatchFlushBrokenNoLimit.cfg BatchFlush.tla          # exit 12, LimitHeld
everystate -config BatchFlushBrokenNoLock.cfg BatchFlush.tla           # exit 12, LimitHeld
everystate -config BatchFlushBrokenDropsRefused.cfg BatchFlush.tla     # exit 12, BufferedOrRun
```

The broken configurations remove one guard each: the read of the job in the transaction of the
flush, the count of the queued runs, the admission lock around that count, and the items that a
refused flush leaves in the buffer.

## Bounds and limits

Two due batches of one job, two API triggers, a quota of one queued run, two pauses and one failed
flush. A pause that commits between the check and the commit of a flush may still see its run, as it
may for an API trigger. The other limits (executing runs, daily cost, the job's rate limit) are
counted under the same lock at the same place, so one count stands for all. The sweep of items that
stayed buffered for a day past their window, and the hold lists of a pass, are left out.
