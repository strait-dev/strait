# Record signing key

## Promise

Every entry of a chain is signed with the one key that `audit_signing_keys` holds for its epoch, so
the verifier accepts it. It holds while transactions roll back and while processes derive different
keys, as they do during a rolling change of `INTERNAL_SECRET`.

## What each action stands for

| Action | Code |
|---|---|
| `Begin` | `store.lockRecordHeads`, in the caller's transaction or in one of its own |
| `Append_` | `store.signingKeyForHead`: the key of the row that was read with the head, from `auditSigningKeyCache` when it was opened from that same row, and a new row from `store.resolveSigningKeyForEpoch` when the epoch has none |
| `Rotate` | `store.RotateAuditSigningKey`: the row of the next epoch and the move of the head. Its `audit.key_rotated` entry is the next `Append_` |
| `Commit` | the commit of the caller's transaction, with its entries and rows |
| `Rollback` | the caller's transaction fails. The process keeps what it remembers |

## Configurations

Every configuration has two processes with different roots.

| File | Model | Result |
|---|---|---|
| `RecordKeys.cfg` | the code | holds |
| `RecordKeysBroken.cfg` | a process uses what it remembers for an epoch without comparing it with the stored row | breaks `EveryEntryVerifies` |
| `RecordKeysBrokenOwnRoot.cfg` | a process signs with the key of its own root and does not read the stored one | breaks `EveryEntryVerifies` |

In `RecordKeysBroken.cfg` process 1 makes a key for the first entry and rolls back. Process 2 stores
its own key with the first entry. Process 1 then signs entry 2 with the key it remembers, which
nobody can look up, and the chain reads as tampered with.
`TestRecordKeyOfARolledBackAppendIsForgotten` runs these steps, and those of a rotation, on
PostgreSQL.

## Bounds and limits

Two epochs of one project, two processes, three entries and two rollbacks. A savepoint that rolls
back in a transaction that commits is not modelled; the test above covers it. A process restart only
empties what it remembers. The chain itself is in [record](../record/README.md).
