# Project purge

## Promise

A purge removes rows only from a project that is still soft-deleted and past the revive window, a
create that revives a project gets it back whole, no unfinished run belongs to a deleted project,
and a purged project leaves nothing behind, whatever order the purge, the create and a run insert
take and wherever the purge crashes. Its Record is deleted only once the project row is gone, never
while a legal hold covers it, only the `strait_purge` database role removes it, and a chain that
was deleted is named in the platform chain.

## What each action stands for

| Action | Code |
|---|---|
| `Delete` | `store.DeleteProject`: row lock, refusal while a run is unfinished, `deleted_at` |
| `Age` | `domain.ProjectReviveWindow` passes |
| `ReviveBegin`, `ReviveLock`, `ReviveCommit` | `store.ProvisionProject` and `store.claimProjectSlug`: `SELECT ... FOR UPDATE` of the deleted project |
| `PurgeList` | `store.ListPurgeableProjects`, outside a transaction |
| `PurgeBegin` | `store.PurgeProjectBatch`: lock and recheck the project row, set `purge_started_at` |
| `PurgeRows`, `PurgeJob`, `PurgeProject` | the rest of `store.PurgeProjectBatch`: one bounded transaction, children before parents |
| `PurgeCrash`, `PurgeResume` | the process dies mid batch, or goes on with a project it listed before |
| `InsertLock`, `InsertCommit` | `store.runProjectLock` and the run insert |
| `RunEnds` | the run reaches a final state |
| `RecordBatch` | `store.PurgeRecordBatch` on the `DATABASE_PURGE_URL` connection: one transaction that calls `record_purge_project` and, when the chain is gone, appends to the platform chain |
| `AppRecordCall` | the application role calling `record_purge_project` itself, only in the mutation that grants it |
| `RecordLog`, `RecordCrash` | the audit entry written apart from the delete, only in the mutation that splits them |
| `LateWrite` | an audit write that arrives at any time, such as a dead-letter replay |
| `PlaceHold`, `ReleaseHold` | a row of `record_legal_holds` |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/purge
everystate Purge.tla                                      # exit 0
everystate -config PurgeBroken.cfg Purge.tla              # exit 12, LiveProjectKeepsRows
everystate -config PurgeBrokenNoMarker.cfg Purge.tla      # exit 12, RevivedProjectIsWhole
everystate -config PurgeBrokenProjectFirst.cfg Purge.tla  # exit 12, NothingLeftBehind
everystate -config PurgeBrokenRecordEarly.cfg Purge.tla   # exit 12, RecordWaitsForThePurge
everystate -config PurgeBrokenRecordHold.cfg Purge.tla    # exit 12, HeldRecordIsKept
everystate -config PurgeBrokenRecordLog.cfg Purge.tla     # exit 12, DeletedRecordIsLogged
everystate -config PurgeBrokenRecordApp.cfg Purge.tla     # exit 12, OnlyThePurgeRoleRemoves
```

The broken configurations remove one guard each:

- `PurgeBroken.cfg` trusts the listing. A create revives the project between the listing and a
  batch, and the batch deletes from a live project.
- `PurgeBrokenNoMarker.cfg` does not mark the project. A create that started inside the window
  revives a project that has already lost a batch.
- `PurgeBrokenProjectFirst.cfg` deletes the project row before its children. A crash leaves rows
  that no later pass lists.
- `PurgeBrokenRecordEarly.cfg` deletes the chain of a project that still has its row.
- `PurgeBrokenRecordHold.cfg` does not look for a legal hold.
- `PurgeBrokenRecordLog.cfg` writes the platform entry after the delete commits. A crash between
  them leaves no trace of the chain.
- `PurgeBrokenRecordApp.cfg` lets the application role call the delete. It removes entries and
  leaves no platform entry.

## Bounds and limits

One project, one purger, one create, one run insert, two batches of child rows, two record entries,
one late write and one legal hold. The advisory lock that keeps a second purger out is not
modelled; the row lock covers it. The chain's hashes are `specs/record`'s subject. How long the
database has seen the project deleted, which `record_purge_project` also checks, is not modelled:
the purge reaches the project row only after the revive window, and the check holds against a role
that writes `deleted_at` itself.
