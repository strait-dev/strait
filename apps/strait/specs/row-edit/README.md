# Row edit

## Promise

- `NoLostChange`: edits that change different settings of one row, and a direct change beside them, all stand.
- `NoRefusal`: no edit is refused because of another one.
- No deadlock: every edit ends.

## What each action stands for

| Action | Code |
|---|---|
| `Read` | the first run of the function given to `api.editRow` reads the row, checks the request and changes its copy |
| `LockTree` | `store.UpdateEnvironment` with a parent and `store.PublishPipeline` with a sub-pipeline take the lock of the project's tree or graph before the row |
| `Write` | the write compares the copy with the row: `store.UpdateJob`, `store.UpdatePipeline`, `store.PublishPipeline`, `store.UpdateEnvironment` and `store.UpdateJobGroup` answer `store.ErrRowChanged` for an old copy |
| `LockTreeThenRow` | `store.LockForEdit`, in a savepoint of the request transaction |
| `ReadAgain` | the second run of the same function, which then writes |
| `DirectWrite` | a statement that changes one setting in place: `store.BatchUpdateJobsEnabled`, `store.PauseJob`, `store.DeactivateExcessCronJobs`, `store.DeleteJobGroup` |

`stamp` is `updated_at`, which every change of a setting raises. `version` is the version of a job or a
pipeline, which only an edit raises.

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/row-edit
everystate RowEdit.tla                                  # exit 0
everystate -config RowEditBroken.cfg RowEdit.tla        # exit 12
```

| Broken configuration | What it changes | What breaks |
|---|---|---|
| `RowEditBroken.cfg` | the write compares nothing | an old copy undoes a newer change |
| `RowEditBrokenVersion.cfg` | the write compares only the version | a batch disable is undone |
| `RowEditBrokenUnlocked.cfg` | the second run does not lock the row | a third change refuses the edit |
| `RowEditBrokenOrder.cfg` | the second run takes the row before the lock of the project | deadlock |

## Bounds and limits

Three edits of one row, each of a setting of its own, and one direct change. Two edits of the same setting
leave the later value, as before. A notification channel is locked before its first read, which is the
second run alone. Edits of several rows at once are in [batch-create](../batch-create/README.md) and
[bulk-item-locks](../bulk-item-locks/README.md): an edit holds one row, so it adds no order between rows.
