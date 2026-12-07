# Leader lock sessions

A scheduler loop keeps one connection for its leader lock for the length of a pass
(`store.Queries.RunWithAdvisoryLock`), and the pass runs its statements on other connections.
With both coming out of one small pool, every connection can end up held by a loop that waits
for a second one. The loops then wait until their contexts end, and so does everything else on
that pool.

The lock sessions therefore have a pool of their own. A loop holds a lock session while it
waits for a background connection, and never the other way round, so no cycle can form whatever
the two sizes are. The main configuration checks that with a single background connection.
`LockSessionsBroken.cfg` takes the lock sessions out of the background pool and deadlocks.

## What each action stands for

| Action | Code |
|---|---|
| `TakeSession` | `RunWithAdvisoryLock` acquires from the pool set by `Queries.SetLockSessionPool` |
| `TakeWork` | a statement of the pass acquires from the background pool |
| `Finish` | the pass returns; the statement's connection and the lock session are released |

## Assumptions

- No pass takes a second leader lock while it holds one. A nested lock would take a second lock
  session and could deadlock a full lock pool.
- Nothing holds a background connection while it waits for a lock session.
