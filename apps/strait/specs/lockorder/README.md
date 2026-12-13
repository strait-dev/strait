# Row lock order

A model of the row locks of the writers that can hold several runs at once: the set moves, the
reaper's batch with its silence fence, the heartbeat batch, the heartbeat of one run and a single
move, the end of a child that a parent awaits, and the spawn of a child.

## Promise

No two of them can wait for each other. Every writer takes the counters of the parents that await
a child it ends, then `runs` rows in id order (the runs it moves and those parents together), and
then `run_attempts` rows in run id order.

## Run it

From `apps/strait`:

```sh
npx everystate specs/lockorder/LockOrder.tla                                                       # passes
npx everystate -config specs/lockorder/LockOrderBrokenBeat.cfg specs/lockorder/LockOrder.tla      # must deadlock
npx everystate -config specs/lockorder/LockOrderBrokenLone.cfg specs/lockorder/LockOrder.tla      # must deadlock
npx everystate -config specs/lockorder/LockOrderBrokenChildEnd.cfg specs/lockorder/LockOrder.tla  # must deadlock
```

## What each actor stands for

| Actor | Code |
|---|---|
| `set` | `moveRunsSQL` (`internal/store/run_moves.go`): `candidates` locks the runs by id, `attempt_locks` their open attempts by run id, and only then does anything write. `Queries.MoveRuns` and the bulk cancels are built on it. `release_late_claims` then locks the open attempts a claim wrote while the statement waited for a run lock, by run id, under the run locks the statement already holds; no other writer takes an attempt lock without its run, so the second round adds no order the model lacks. |
| `silent` | the silence fence of `Queries.MoveRuns` (`internal/store/run_move_batch.go`) and of the single move (`moveRun`): the run first, then the attempt whose heartbeat the move compares. |
| `beat` | `Queries.BatchUpdateHeartbeat` (`internal/store/run_moves.go`) with more than one run. |
| `lone` | `beatRuns` with one run: a plain update of its open attempt (`runHeartbeatOneSQL`), which holds that one row and waits for no other. |
| none | `Queries.RecordCallsSent` (`internal/store/run_charge.go`) locks several open attempts, by run id, and with `NOWAIT`: it never waits for a lock, so it cannot be part of a cycle and has no actor. |
| `single` | `moveRun` of a run no parent awaits: the run it updates, then the attempt its effects close, or the one a claim opened while it waited for the run. |
| `ends` | the statement that ends a child its parent awaits (`runChildEndEffect`, `end_awaited_child`): with the guard, `runChildEndCounters` takes the parent's counter, then the child, then the parent in the function, then the child's attempt; without it the child, then the counter and the parent inside the function. |
| `spawn` | `store.CountChildRunsForUpdate`: the counter of the parent, then the parent. |

## What the guards are for

| Constant | Without the guard | Configuration |
|---|---|---|
| `SetOrdersAttempts` | the effects close attempts in whatever order the plan reads them | `LockOrderBroken.cfg` |
| `SilenceLocksRunFirst` | the reaper holds an attempt and waits for its run, which a completion holds | `LockOrderBrokenSilence.cfg` |
| `BeatOrdered` | the heartbeat batch takes attempts in plan order | `LockOrderBrokenBeat.cfg` |
| `LoneBeatHoldsOne` | the statement that takes no explicit lock is used for two runs, whose update takes attempts in plan order | `LockOrderBrokenLone.cfg` |
| `EndLocksParentFirst` | the end of a child holds the child and waits for its parent, which a bulk move of both holds while it waits for the child (RUNS-269) | `LockOrderBrokenChildEnd.cfg` |

The parent is older than its child, which is the case that deadlocked: a bulk move of both takes
the parent first, the end of the child takes the child first. `runChildEndCounters`
(`internal/store/run_child_end_locks.go`) reads the ids the statement moves without locking them,
finds the parents that wait for one of those children and locks their counters first. The end of
one child holds nothing else, so every statement that moves a child with its parent meets it at
the counter. A set move (`runChildEndLocks`) also locks the rows it moves and those parents in one
`ORDER BY id` step before its candidates: another set move that holds the parent and a run this one
holds would otherwise wait for it, as the function takes the parent last. The gate is a condition
that names no column, so Postgres evaluates it before it reads the rows it guards. A set move does
this in its one statement; the single move takes only the counter. A statement that ends no awaited
child finds no parent and locks as before. The promotion and pause moves, which end nothing, skip the step. A transaction that locks
a run itself before it ends a child keeps its own order: the model covers statements, not the
transactions that wrap them.

The heartbeat statement (`runHeartbeatSQL`) keeps `BeatOrdered` by locking its attempts
`ORDER BY a.run_id` in a materialized step and updating what that step returns. That lock is a
write-ahead log record for each attempt on top of the update. A plain update cannot be given the
order, because the plan decides which row it takes first, so only a statement that writes one
attempt (`beatRuns` with one id) skips the lock.

## Left out

Rows no two writers share, such as the timeline and outbox inserts. Endpoint circuit rows are
written in key order by the batch.
