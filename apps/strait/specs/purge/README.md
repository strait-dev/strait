# Project purge

## Promise

A purge removes rows only from a project that is still soft-deleted and past the revive window, a
create that revives a project gets it back whole, no unfinished run belongs to a deleted project,
and a purged project leaves nothing behind, whatever order the purge, the create and a run insert
take and wherever the purge crashes.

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

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/purge
everystate Purge.tla                                      # exit 0
everystate -config PurgeBroken.cfg Purge.tla              # exit 12, LiveProjectKeepsRows
everystate -config PurgeBrokenNoMarker.cfg Purge.tla      # exit 12, RevivedProjectIsWhole
everystate -config PurgeBrokenProjectFirst.cfg Purge.tla  # exit 12, NothingLeftBehind
```

The broken configurations remove one guard each:

- `PurgeBroken.cfg` trusts the listing. A create revives the project between the listing and a
  batch, and the batch deletes from a live project.
- `PurgeBrokenNoMarker.cfg` does not mark the project. A create that started inside the window
  revives a project that has already lost a batch.
- `PurgeBrokenProjectFirst.cfg` deletes the project row before its children. A crash leaves rows
  that no later pass lists.

## Bounds and limits

One project, one purger, one create, one run insert and two batches of child rows. The advisory
lock that keeps a second purger out is not modelled; the row lock covers it. The Record tables the
purge keeps are outside the model.
