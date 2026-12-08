# Row lock order

A model of the row locks of the writers that can hold several runs at once: the set moves, the
reaper's batch with its silence fence, the heartbeat batch, the heartbeat of one run and a single
move.

## Promise

No two of them can wait for each other. Every writer takes `runs` rows in id order and then
`run_attempts` rows in run id order.

## Run it

From `apps/strait`:

```sh
npx everystate specs/lockorder/LockOrder.tla                                                       # passes
npx everystate -config specs/lockorder/LockOrderBrokenBeat.cfg specs/lockorder/LockOrder.tla      # must deadlock
npx everystate -config specs/lockorder/LockOrderBrokenLone.cfg specs/lockorder/LockOrder.tla      # must deadlock
```

## What each actor stands for

| Actor | Code |
|---|---|
| `set` | `moveRunsSQL` (`internal/store/run_moves.go`): `candidates` locks the runs by id, `attempt_locks` their open attempts by run id, and only then does anything write. `Queries.MoveRuns` and the bulk cancels are built on it. `release_late_claims` then locks the open attempts a claim wrote while the statement waited for a run lock, by run id, under the run locks the statement already holds; no other writer takes an attempt lock without its run, so the second round adds no order the model lacks. |
| `silent` | the silence fence of `Queries.MoveRuns` (`internal/store/run_move_batch.go`) and of the single move (`moveRun`): the run first, then the attempt whose heartbeat the move compares. |
| `beat` | `Queries.BatchUpdateHeartbeat` (`internal/store/run_moves.go`) with more than one run. |
| `lone` | `beatRuns` with one run: a plain update of its open attempt (`runHeartbeatOneSQL`), which holds that one row and waits for no other. |
| `single` | `moveRun`: the run it updates, then the attempt its effects close. |

## What the guards are for

| Constant | Without the guard | Configuration |
|---|---|---|
| `SetOrdersAttempts` | the effects close attempts in whatever order the plan reads them | `LockOrderBroken.cfg` |
| `SilenceLocksRunFirst` | the reaper holds an attempt and waits for its run, which a completion holds | `LockOrderBrokenSilence.cfg` |
| `BeatOrdered` | the heartbeat batch takes attempts in plan order | `LockOrderBrokenBeat.cfg` |
| `LoneBeatHoldsOne` | the statement that takes no explicit lock is used for two runs, whose update takes attempts in plan order | `LockOrderBrokenLone.cfg` |

The heartbeat statement (`runHeartbeatSQL`) keeps `BeatOrdered` by locking its attempts
`ORDER BY a.run_id` in a materialized step and updating what that step returns. That lock is a
write-ahead log record for each attempt on top of the update. A plain update cannot be given the
order, because the plan decides which row it takes first, so only a statement that writes one
attempt (`beatRuns` with one id) skips the lock.

## Left out

Rows no two writers share, such as the timeline and outbox inserts. Endpoint circuit rows are
written in key order by the batch.
