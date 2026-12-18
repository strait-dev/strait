# The order of locks of usage admissions

Two transactions that each admit several runs. [usagelease](../usagelease/README.md) has one admission in a
transaction, so it cannot see the order in which a transaction takes its locks.

## Promise

No two transactions wait for each other (`NoCycle`). Postgres ends such a wait with 40P01. `store.Queries.RunInTx`
tries a transaction it began again, but not one that its caller began, such as the transaction of a request.

The code keeps the promise for a transaction that admits its runs with one call for each project, as a batch does
(`queue.UsageRunAdmission`). It does not for one that calls more than once for the same project: see the finding.

## Run it

```sh
cd apps/strait && scripts/check-specs.sh usage-admit-order
```

## What each action stands for

| Action | Code |
|---|---|
| `Choose`, `Spend` | `usage.Service.Admit` on a lease: the update of the shard row (`store.Queries.SpendUsageLease`) locks it until the transaction ends. |
| `Exact` | `usage.Service.Admit` without a slice: the advisory lock of the limit, then the read. |
| `Revoke` | `store.Queries.RevokeUsageLeases`, which waits for the transactions that wrote the shard. |
| `LockAhead` | not in the code: the advisory lock taken before the first spend. |

## Configurations

| Configuration | What it shows |
|---|---|
| `UsageAdmitOrder.cfg` | batches of two projects, one admission each, projects in id order |
| `UsageAdmitOrderBroken.cfg` (`Sorted`) | the same with the projects in the order the runs came in; it fails `NoCycle` |
| `UsageAdmitOrderFinding.cfg` | two admissions on one limit in a transaction: the first spends a lease, the second needs the lock, and another transaction holds that lock and waits for the spend. A send that fans out to several subscriptions and a bulk replay admit this way |
| `UsageAdmitOrderLockFirst.cfg` (`LockFirst`) | with the lock taken first, several admissions on one limit do not wait for each other. It costs a statement, and every other exact check of the project waits for the whole transaction |

## Bounds

Two transactions, at most two projects and two admissions on each. One shard row stands for the rows of a lease, so
two spends wait for each other here where two connections seldom share a row. Refills, flushes and expiry are in
`usagelease`.
