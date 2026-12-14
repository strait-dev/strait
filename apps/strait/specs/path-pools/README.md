# Pools per path

API requests, the requests that create runs, and the work due at a time each have a connection pool
of their own (`store.PlanPools`). The model has a few units of work per path and one size for every
pool, and checks two promises in every order of steps:

- `FullPoolStopsOnlyItsPath`: a path with no work in flight can always start some, whatever the other
  paths hold. `PathPoolsBroken.cfg` puts triggers on the API pool (`OwnPools = FALSE`), and a burst of
  triggers then leaves API requests no connection.
- `NoPathsWaitForEachOther`: the API and trigger pools are never full of work that waits for a
  connection of the other one. `PathPoolsBrokenCrossing.cfg` lets a request take its second connection
  from the other pool (`Crossing = TRUE`), and two pools full of such requests wait for ever. A request
  is therefore marked once, before anything of it reaches the database, and stays on one of the two.

## What each action stands for

| Action | Code |
|---|---|
| `Take` | a request or a pass acquires its first connection; `ScopedPool` picks the pool from `store.TriggerContext`, and a scheduler loop from the `TimerPath` or the store it was built with |
| `Finish` | the statement or the transaction ends and the connection goes back |
| `Ask`, `TakeSecond` | a request that holds a connection of one pool acquires from the other; no code does, so `Crossing` is `FALSE` |

## Assumptions

- A request may also take a background connection, for a statement that spans projects. Background work
  never asks for an API or trigger connection, so that adds no cycle and the model leaves it out.
- A second connection of the same pool is not in the model. Code that may hold one does not wait for
  another: see `store.HoldsConnection`.
- Analytics and dispatch are paths like the others and add no new order of steps.
