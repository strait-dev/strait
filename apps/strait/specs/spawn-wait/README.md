# Awaited spawns

## Promise

A run that its children resumed is waiting on nothing and is never timed out by that wait, a
crash never leaves a run waiting on a wait that has timed out, and a project never has more open
event waits from SDK calls than its `event_triggers` limit.

## What each action stands for

| Action | Code |
|---|---|
| `Lock`, `Count` | `usage.Service.AdmitResource`, called through `Server.admitEventTrigger` |
| `Commit` | the commit of an awaited spawn in `Server.createChildRun`; `Server.openSDKWait` (wait-for-event) has the same shape |
| `Resume` | any move from `waiting` to `queued`; the close is the `run_wait_close` effect in `store.RunMoveEffects` |
| `Claim` | a worker claims the resumed run |
| `List` | `store.TakeDueTimers`: the timer leader takes the wait's due timer. The code does this in the transaction of `Mark`, so the model allows more orders than happen |
| `Mark` | `TimerDriver.timeOutWaits`: it locks the run, marks the wait and ends the run in one transaction |
| `TimeOut` | the move of the run in a transaction of its own, which no code does any more |
| `Crash` | the process dies between two transactions of a pass |
| `Expire` | time passing |

`List`, `Mark` and `TimeOut` are one transaction in the code, which locks the run
(`store.LockRunsOfEventWaits`) before it takes the wait. The model lets other steps run between
them, so it allows more interleavings than the code has.

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/spawn-wait
everystate SpawnWait.tla                                       # exit 0
everystate -config SpawnWaitBroken.cfg SpawnWait.tla           # exit 12, NoOpenWaitAfterResume
everystate -config SpawnWaitBrokenMark.cfg SpawnWait.tla       # exit 12, ClosedStaysClosed
everystate -config SpawnWaitBrokenAnyState.cfg SpawnWait.tla   # exit 12, ResumedNotTimedOut
everystate -config SpawnWaitBrokenNoLock.cfg SpawnWait.tla     # exit 12, LimitHeld
everystate -config SpawnWaitBrokenCrash.cfg SpawnWait.tla      # exit 12, NotStranded
```

The broken configurations remove one guard each:

- `SpawnWaitBroken.cfg` resumes the run and leaves its wait open.
- `SpawnWaitBrokenMark.cfg` writes `timed_out` over a trigger that was closed after it was
  listed.
- `SpawnWaitBrokenAnyState.cfg` marks the wait and moves the run in two transactions, and times the
  run out from whatever state it is in. The run is resumed between the mark and the move.
- `SpawnWaitBrokenNoLock.cfg` counts and inserts without the lock, and two spawns pass the limit
  together.
- `SpawnWaitBrokenCrash.cfg` marks the wait and ends the run in two transactions. The process dies
  between them, and the run waits on a wait no pass will list again.

## Bounds and limits

Two runs, one wait each, a limit of one. Pause is not modelled: the timer leader also times out a paused
run, which keeps what it did before. Waits of workflow steps are not modelled: the limit neither
counts nor refuses them.

## Run moves

`RunMovesLegal` checks every step of the run state against the move table of `internal/domain`, taken from [RunFSM](../common/README.md). `run` takes the real states of the parent: `running`, `waiting`, `queued` and `timed_out`.
