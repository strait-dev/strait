# Awaited spawns

## Promise

A run that its children resumed is waiting on nothing and is never timed out by that wait, and a
project never has more open event waits from SDK calls than its `event_triggers` limit.

## What each action stands for

| Action | Code |
|---|---|
| `Lock`, `Count` | `usage.Service.AdmitResource`, called through `Server.admitEventTrigger` |
| `Commit` | the commit of an awaited spawn in `Server.createChildRun`; `Server.openSDKWait` (wait-for-event) has the same shape |
| `Resume` | any move from `waiting` to `queued`; the close is the `run_wait_close` effect in `store.RunMoveEffects` |
| `Claim` | a worker claims the resumed run |
| `List` | `store.ListExpiredEventTriggers` |
| `Mark` | `store.UpdateEventTriggerStatusFrom` in `Reaper.reapExpiredEventTriggers` |
| `TimeOut` | `Reaper.timeOutWaitingRun`: it reads the run and moves it from that state |
| `Expire` | time passing |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/spawn-wait
everystate SpawnWait.tla                                       # exit 0
everystate -config SpawnWaitBroken.cfg SpawnWait.tla           # exit 12, NoOpenWaitAfterResume
everystate -config SpawnWaitBrokenMark.cfg SpawnWait.tla       # exit 12, ClosedStaysClosed
everystate -config SpawnWaitBrokenAnyState.cfg SpawnWait.tla   # exit 12, ResumedNotTimedOut
everystate -config SpawnWaitBrokenNoLock.cfg SpawnWait.tla     # exit 12, LimitHeld
```

The broken configurations remove one guard each:

- `SpawnWaitBroken.cfg` resumes the run and leaves its wait open.
- `SpawnWaitBrokenMark.cfg` writes `timed_out` over a trigger that was closed after the reaper
  listed it.
- `SpawnWaitBrokenAnyState.cfg` times the run out from whatever state it is in. The run is resumed
  between the mark and the move.
- `SpawnWaitBrokenNoLock.cfg` counts and inserts without the lock, and two spawns pass the limit
  together.

## Bounds and limits

Two runs, one wait each, a limit of one. Pause is not modelled: the reaper also times out a paused
run, which keeps what it did before. Workflow `wait_for_event` steps open event triggers without
the limit check, so the limit holds for SDK calls only.
