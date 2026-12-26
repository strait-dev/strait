# Leader lock sessions

A scheduler loop keeps one connection for its leader lock for the length of a pass
(`store.Queries.RunWithAdvisoryLock`), and the pass runs its statements on other connections.
With both coming out of one small pool, every connection can end up held by a loop that waits
for a second one. The loops then wait until their contexts end, and so does everything else on
that pool.

The lock sessions therefore have a pool of their own. A loop holds a lock session while it
waits for a background connection, and never the other way round, so no cycle can form whatever
the two sizes are. `store.PlanPools` gives them one in every process that runs the scheduler, also when the
budget is too small for a pool per path; only under 6 connections do they share the one pool. The main configuration checks that with a single background connection.
`LockSessionsBroken.cfg` takes the lock sessions out of the background pool and deadlocks.

A pass that asked for a second leader lock would hold one session while it waited for another.
`LockSessionsBrokenNested.cfg` allows that and deadlocks with the separate pool in place, which
is why `RunWithAdvisoryLock` refuses it.

## What each action stands for

| Action | Code |
|---|---|
| `TakeSession` | `RunWithAdvisoryLock` acquires from the pool set by `Queries.SetLockSessionPool` |
| `TakeWork` | a statement of the pass acquires from the background pool |
| `Finish` | the pass returns; the statement's connection and the lock sessions are released |
| `AskSecond`, `TakeSecond` | `RunWithAdvisoryLock` called with a pass's context; `store.EnterLeaderPass` refuses it, so `Nesting` is `FALSE` in the code |

## Assumptions

- A pass passes its context down. The guard sees a nested lock through the context only, so a
  pass that starts work on a fresh context is not seen.
- Nothing holds a background connection while it waits for a lock session.
- A pass marked `WithLongPass` first waits for one of the turns long passes share. It holds no connection
  while it waits, and no other pass waits for a turn, so this adds no cycle and the model leaves it out.
