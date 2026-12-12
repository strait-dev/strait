# rowclaim

How several nodes lease rows of one table without `FOR UPDATE SKIP LOCKED`. A node reads the rows
that look free, locks them one at a time in key order, checks each is still free once it holds
them all, and writes its lease on the rows that are. A lock that waits is a wait for a statement
of a few milliseconds, never for a node's whole pass.

It is the claim of `ClaimDueWebhookDeliveries` (which hosts it picks is
[webhookclaim](../webhookclaim/README.md)), `ClaimPendingNotificationDeliveries`,
`DeleteAuditDeadletterOlderThanWithAudit`, `ClaimLogDrains`, and `ClaimRecoverableWorkerTaskResults`.
The last one has no lease clock: its claim is the move from `result_received` to `finalizing`, and
the finalizer's `ResetWorkerTaskFinalizingToResultReceived` stands for `Expire`.

A claim keeps the lock of a row that changed under it until its statement ends, so every other
statement that writes several rows of a claimed table must lock them in key order too, or it can
wait on a row a claim holds while the claim waits on one it holds. `claimedTableWriters` in
`internal/store/writer_lock_order_test.go` lists every such writer and fails when a new one is
added without saying how it orders its locks. The project purge builds its statements from a table
name, so `TestProjectPurgeLocksClaimedTablesInKeyOrder` holds its steps for these tables to
`purgeOrdered`, which locks in key order; the other tables it purges are not leased by claims.

## Promises

| Name | Meaning |
|---|---|
| `NoDoubleLease` | a lease is never written over a live one, so two nodes never send the same row |
| `SendersHoldTheLease` | a node sends only a row whose lease is its own |
| `EveryRowIsSent` | every row is sent in the end, including the rows a node died holding, once their lease expires |

## Configurations

| File | Change | Result |
|---|---|---|
| `RowClaim.cfg` | the design: key order, check again after the lock | passes |
| `RowClaimBroken.cfg` | the lease is written on every row read, as when the second node wakes from its wait without looking again | two nodes lease one row |
| `RowClaimBrokenUnordered.cfg` | the locks are taken in any order | two nodes each wait for the row the other holds. PostgreSQL ends such a wait by aborting one statement, so in the code it is a failed claim, not a hang; the key order is what keeps it from happening |

## What each action stands for

| Action | Code |
|---|---|
| `Pick` | the candidate read of each claim, with no lock |
| `Lock` | the `FOR UPDATE` primary key lookup of each row, in key order |
| `Write` | the `UPDATE` that sets the lease, with the conditions repeated in its `WHERE` |
| `Send` | the node delivers the row and writes the outcome under its claim token |
| `Crash`, `Expire` | a node dies with rows leased; the lease passes `lease_expires_at` |

## Left out

Which rows a claim reads and how many (the window, the host walk and the per-host limits are
`webhookclaim`), the order of the rows between nodes, and retries after a failed send.
