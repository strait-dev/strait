# Project delete alerts

## Promise

Every project delete that is not revived reaches the platform chain exactly once, and the operator
webhook is called for it at most once.

## What each action stands for

| Action | Code |
|---|---|
| `Delete`, `Revive` | any change of `projects.deleted_at`; the `project_tombstone` trigger records it |
| `List` | `store.ListUnannouncedProjectDeletes`, a read outside the appending transaction |
| `Append` | `store.AnnounceProjectDelete`: under the platform head lock, check again and append `project.delete_requested` |
| `Notify` | `Retention.announceProjectDeletes` logging the warning and calling the operator webhook |
| `Crash` | a scheduler stopping at any step |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/delete-alert
everystate DeleteAlert.tla                                            # exit 0
everystate -config DeleteAlertBroken.cfg DeleteAlert.tla       # exit 12, AtMostOneEntry
everystate -config DeleteAlertBrokenPerProject.cfg DeleteAlert.tla    # exit 13, EveryStandingDeleteIsAnnounced
```

The broken configurations remove one guard each:

- `DeleteAlertBroken.cfg` appends what it listed without looking again. Two schedulers list
  the same delete and both append it.
- `DeleteAlertBrokenPerProject.cfg` marks the project as announced, not the delete. A project that
  is revived and deleted again is not announced the second time.

## Bounds and limits

Two schedulers, three deletes of one project, two crashes. The webhook is not retried across
sweeps: a crash after the commit, or a receiver that stays down, loses the call, and the platform
chain entry and the log are what remain. The advisory lock of the job is not modelled, so the model
holds without it. Only deletes of the last 30 days are listed, which is not modelled.
