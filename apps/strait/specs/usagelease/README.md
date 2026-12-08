# Usage leases

A model of one metered limit shared by several nodes. A node leases a slice of what is left and
spends it from memory, and every spend is also written to the lease's row in the caller's
transaction. A call that finds no slice takes the exact path under the limit's advisory lock.
Leases are flushed into the daily counts, returned, taken back for an exact decision, and reaped
when they expire or their node dies.

## Promise

Committed usage never passes the limit. `usage_daily` plus the lease rows is exactly the committed
usage, whatever rolls back or crashes. A call is refused only when the limit is used up: a limit
reached exactly is allowed, and two callers at limit minus one see exactly one allowed.

## Run it

From `apps/strait`:

```sh
everystate -workers auto specs/usagelease/UsageLease.tla                                                   # passes
everystate -workers auto -config specs/usagelease/UsageLeaseBroken.cfg specs/usagelease/UsageLease.tla     # must fail
```

## What each action stands for

| Action | Code |
|---|---|
| `Take` | `usage.Service.Admit` or `Prepare`: the node's allocator (`internal/usage/lease.go`) takes the amount from its slice under a mutex. |
| `GoExact` | `usage.Service.Admit` when the node has no slice, or `RunLeases` is not running. `Prepare` leaves such a call to `Admit`. |
| `Write` | `store.Queries.SpendUsageLease`, or the same update inside the run insert (`store.UsageRunWrite`): `UPDATE usage_lease_shards` on the shard of the caller's connection, in the caller's transaction. No row means the lease was taken back: the node drops it and decides exactly. |
| `ExactLock`, `ExactDecide` | `usage.Service.check`: `usage.Store.Lock`, then one statement reads usage and leased amounts (`store.Queries.UsageCommitted`). The lock is held until the caller's transaction ends. |
| `ExactRevoke` | `store.Queries.RevokeUsageLeases`: delete the shards, which waits for transactions writing them, add what they counted to `usage_daily`, delete the leases. |
| `Commit`, `Rollback` | the caller's transaction (a trigger, in `internal/queue`). |
| `Refill` | `store.Queries.GrantUsageLease`, called by `usage.Service.RunLeases` in its own transaction under the advisory lock. |
| `Flush` | `store.Queries.FlushUsageLeases`. It locks the lease's shards, so it waits for the transactions counting into them (`WaitInflight`) and then moves everything they committed. |
| `Release` | `RunLeases` dropping a slice at shutdown or when its meter is idle, before it returns the row. |
| `Reap` | `store.Queries.ReturnUsageLeases` (return) and `store.Queries.ReapUsageLeases` (expiry). |
| `Crash` | the process dying: its memory goes, its transactions roll back, its leases stay until they expire. |

## What the guards are for

| Configuration | Without the guard | Fails |
|---|---|---|
| `UsageLeaseBroken.cfg` (`ShardMustExist`) | a node spends a slice whose lease was taken back | `NeverExceeded` |
| `UsageLeaseBrokenReturn.cfg` (`WaitInflight`) | a spend that commits after its row was read is lost | `CountedOnce` |
| `UsageLeaseBrokenRevoke.cfg` (`Revoke`) | unused slices on other nodes refuse a call that fits | `NoFalseRefusal` |
| `UsageLeaseBrokenRefill.cfg` (`RefillLocks`) | a slice is cut from room an uncommitted exact call holds | `NeverExceeded` |
| `UsageLeaseBrokenMemory.cfg` (`DurableSpend`) | a crash loses spends of committed transactions | `CountedOnce` |

`MemoryStore` and a limit in `warn` mode take the exact path only.

## Bounds and assumptions

`UsageLease.cfg`: 2 nodes, 4 callers of one unit, a limit of 3 whose last unit is never leased,
slices of up to 2, 3 leases, 1 crash. `UsageLeaseNoTail.cfg` leases the whole limit, with 3
callers against a limit of 2, to show the promises do not depend on the last stretch.

- Expiry has no guard on the node: a lease can be reaped under a node that is still spending it,
  so safety does not depend on clocks.
- One window. A call checked against a day and a month limit takes one slice that fits both.
- Callers admit one unit. A larger amount takes the slice only when the slice covers it.
- One row per lease stands for its shards. Shards only spread row locks, and everything that
  takes a lease back deletes all of them.
