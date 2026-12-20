# Bulk requests over runs of several kinds

## Promise

Two bulk cancels, or two bulk replays, that name job runs, pipeline runs and workflow runs never deadlock
with each other or with a request for one run beside them, whatever runs they name and in whatever order.

## What each action stands for

| Action | Code |
|---|---|
| `Init` (cancel) | `runs.Controls.CancelAll` takes the locks with `pipelines.RunKind.LockCancel`: first the rows of the named pipeline runs together with the pipeline runs whose steps the named job runs execute, in one statement (`store.LockPipelineRunTreesScoped`), then the job runs of the steps of all of those together with the other named runs, in one statement (`runs.TreeLocker`), which takes every unfinished run below them, for a workflow run in every project, and the counters and rows of the parents that wait for one of them. Then each kind cancels its own runs: pipelines, jobs, workflows |
| `Init` (replay) | `runs.Controls.ReplayAll` takes the admission lock of the project when a limit counts a replay (`store.LockProjectAdmission`), the pipeline runs (`pipelines.RunKind.LockReplayRows`), the dead letters (`store.LockDeadLetterRuns`) and the run limits of the pipelines (`pipelines.RunKind.LockReplayLimits`). Then it replays each run in a savepoint, pipeline runs first |
| `Take` | one row lock or advisory lock: up front, and again in the cancel or replay of each run, which then holds it already |
| `Commit` | the end of the transaction of the request, which releases every lock |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/bulk-kinds
everystate BulkKinds.tla                                         # exit 0, cancel
everystate -config BulkKindsReplay.cfg BulkKinds.tla             # exit 0, replay
everystate -config BulkKindsBroken.cfg BulkKinds.tla             # exit 12, NoDeadlock
everystate -config BulkKindsBrokenOwnersAfter.cfg BulkKinds.tla  # exit 12, NoDeadlock
everystate -config BulkKindsBrokenOwnProject.cfg BulkKinds.tla   # exit 12, NoDeadlock
everystate -config BulkKindsBrokenReplayByKind.cfg BulkKinds.tla # exit 12, NoDeadlock
everystate -config BulkKindsBrokenLimitsFirst.cfg BulkKinds.tla  # exit 12, NoDeadlock
```

`BulkKindsBroken.cfg` cancels kind by kind with no locks up front: the job run of one request holds a
pipeline run that the other request wants next. `BulkKindsBrokenOwnersAfter.cfg` locks the pipeline runs of
the named job runs in a second statement. `BulkKindsBrokenOwnProject.cfg` locks only the runs of its own project up
front, so the cancel of a workflow run meets the runs below it in the order of the workflow runs, while a request of
the other project holds them by id. `BulkKindsBrokenReplayByKind.cfg` finishes the pipeline runs before
it takes the admission lock. `BulkKindsBrokenLimitsFirst.cfg` takes the run limits before the pipeline runs,
while a replay of one run takes them after.

## Bounds and limits

Two bulk requests and one request for one run, over two pipeline runs with one step each, two workflow
runs with a run of another project below each, and two dead letters, with every choice of the runs each request names. A request is a list of locks. The
order of the rows inside one statement is taken to be one order for everybody: `specs/cancel-tree` covers the
trees, and `specs/bulk-replay` the run limits of pipelines and sub-pipelines. Cancels and replays are checked
apart: a cancel moves runs that have not ended and a replay reads runs that have, so they share only locks that
both take last. The run limits that `specs/bulk-replay` leaves out are left out here too: they can still end in a
deadlock, which fails the whole request, and it changes nothing. Jobs that wait for a canceled run are released after
the commit, so they are in no cycle.
