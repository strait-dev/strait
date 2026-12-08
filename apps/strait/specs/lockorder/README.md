# Row lock order

A model of the row locks of the writers that can hold several runs at once: the set moves, the
reaper's batch with its silence fence, the heartbeat batch and a single move.

## Promise

No two of them can wait for each other. Every writer takes `runs` rows in id order and then
`run_attempts` rows in run id order.

## Run it

From `apps/strait`:

```sh
npx everystate specs/lockorder/LockOrder.tla                                                       # passes
npx everystate -config specs/lockorder/LockOrderBrokenBeat.cfg specs/lockorder/LockOrder.tla      # must deadlock
```

## What each actor stands for

| Actor | Code |
|---|---|
| `set` | `moveRunsSQL` (`internal/store/run_moves.go`): `candidates` locks the runs by id, `attempt_locks` their open attempts by run id, and only then does anything write. `Queries.MoveRuns` and the bulk cancels are built on it. |
| `silent` | the silence fence of `Queries.MoveRuns` (`internal/store/run_move_batch.go`) and of the single move (`moveRun`): the run first, then the attempt whose heartbeat the move compares. |
| `beat` | `Queries.BatchUpdateHeartbeat` (`internal/store/run_moves.go`). |
| `single` | `moveRun`: the run it updates, then the attempt its effects close. |

## What the guards are for

| Constant | Without the guard | Configuration |
|---|---|---|
| `SetOrdersAttempts` | the effects close attempts in whatever order the plan reads them | `LockOrderBroken.cfg` |
| `SilenceLocksRunFirst` | the reaper holds an attempt and waits for its run, which a completion holds | `LockOrderBrokenSilence.cfg` |
| `BeatOrdered` | the heartbeat batch takes attempts in plan order | `LockOrderBrokenBeat.cfg` |

The heartbeat statement (`runHeartbeatSQL`) keeps `BeatOrdered` by locking its attempts
`ORDER BY a.run_id` in a materialized step and updating what that step returns.

## Left out

Rows no two writers share, such as the timeline and outbox inserts. Endpoint circuit rows are
written in key order by the batch.
