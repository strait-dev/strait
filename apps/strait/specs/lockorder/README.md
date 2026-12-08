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

`BeatOrdered` is a promise the heartbeat statement has to keep. It must lock its attempts
`ORDER BY a.run_id` before it updates them:

```sql
WITH beating AS MATERIALIZED (
	SELECT a.id FROM unnest($1::uuid[], $2::bigint[]) AS held(run_id, generation)
	JOIN runs r ON r.id = held.run_id
	JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt
	WHERE a.outcome IS NULL AND (held.generation = 0 OR a.claim_generation = held.generation)
	ORDER BY a.run_id
	FOR NO KEY UPDATE OF a
)
UPDATE run_attempts a SET heartbeat_at = now() FROM beating b WHERE a.id = b.id
```

## Left out

Rows no two writers share, such as the timeline and outbox inserts. Endpoint circuit rows are
written in key order by the batch.
