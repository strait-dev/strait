# Child limit

Several requests spawning or continuing from one run at once, against `max_child_runs`.

```sh
cd apps/strait
everystate -config specs/child-limit/ChildLimit.cfg specs/child-limit/ChildLimit.tla
```

## Promises

1. A run never starts more than `max_child_runs` runs, however many requests race.
2. A run that ended and was deleted by retention still counts.

## What each action stands for

| Action | Code |
|---|---|
| `Lock` | the upsert in `store.CountChildRunsForUpdate`, which locks the parent's counter row and returns `started_children` |
| `Refuse` | `Server.createChildRun` answering `child_limit` |
| `Commit` | the commit of `createChildRun`: the run insert, whose `run_child_started` CTE adds to `started_children` |
| `Rollback` | any other refusal or a crash before the commit |
| `Retention` | the retention sweep deleting an ended run |

`ReadEarly` and `Add` exist only in the broken configurations.

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `ChildLimit.cfg` | none | passes |
| `ChildLimitBroken.cfg` | the total is read before the row is locked | two requests pass the check together |
| `ChildLimitBrokenLateAdd.cfg` | the total is added to after the commit | the next request reads a total that is short |
| `ChildLimitBrokenRecount.cfg` | the limit counts the child rows that exist | a deleted child makes room for one more |

## Bounds and limits

Three requests and a limit of two. One parent. A run that an on-complete trigger starts adds to
the total without being held to the limit, as it did when the limit counted rows; the model leaves
it out.
