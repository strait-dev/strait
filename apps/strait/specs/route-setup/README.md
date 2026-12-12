# Queue route setup

The first run of a queue route in a process sets the route up on a connection of the queue's own
(`ensureRouteCached`), one caller at a time. A caller that holds a transaction holds one connection
of the pool the setup needs a second one from, so with every connection held by such a caller the
setup waits for a connection that only the end of a waiting transaction frees.

The fix is a bound at the guard, not a change to the setup statements: a caller that holds a
transaction waits `routeTxWait` and gets an `UnpreparedRoutesError`, which makes it roll back
(freeing its connection) and set the route up holding nothing. Call sites that can prepare first do
(`runs.Admission.Guard`, `api.prepareQueueRoute` for replays); the outbox flusher prepares after
the rollback and retries.

`RouteSetup.cfg` checks that every caller finishes and the route is set up, with three
transaction holders on a pool of two (and of one, in `RouteSetupOneConnection.cfg`).
`RouteSetupBroken.cfg` makes the holders wait without a bound and deadlocks.

## What each action stands for

| Action | Code |
|---|---|
| `Begin` | a request, flusher pass or fire opens its transaction |
| `UseCached` | `setUpRoute` finds `state.configured` set |
| `TakeLock` | `setUpRoute` takes the route's `setup` channel |
| `Acquire` | `setUpRoute` acquires a pool connection for the setup |
| `Setup` | `ensureRoute` runs and the connection and the channel are given back |
| `GiveUp` | the bounded wait ends: `UnpreparedRoutesError`, then the caller rolls back |
| `PrepareAfter`, `Prepared` | `PrepareRoutes` from a caller that holds nothing |

## Assumptions

- A pool connection comes back when its holder ends; nothing else holds one while it waits.
- The model has one route.
