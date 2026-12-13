# Bulk replay of workflow runs

## Promise

Two bulk replays, or a bulk replay and a start of one workflow, never deadlock on the run limit
locks of their workflows and sub-workflows, whatever order they name their runs in.

## What each action stands for

| Action | Code |
|---|---|
| `Init` | `api.lockReplayRunLimits` takes the run limit lock of every workflow the request may start a run of, its sub-workflows included, with `store.LockWorkflowRunLimits`: a workflow before its sub-workflows, ties by id. Then `api.handleBulkReplayWorkflowRuns` takes its items in the order of `api.replayOrder` |
| `Take` | `pg_advisory_xact_lock`: up front, and again in `store.CreateWorkflowRunBootstrap` for the replay and for each sub-workflow it starts |
| `Commit` | `api.rlsTxMiddleware` commits the request transaction, which releases every lock |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/bulk-replay
everystate BulkReplay.tla                                    # exit 0
everystate -config BulkReplayBroken.cfg BulkReplay.tla       # exit 12, NoDeadlock
everystate -config BulkReplayBrokenById.cfg BulkReplay.tla   # exit 12, NoDeadlock
```

`BulkReplayBroken.cfg` takes each lock at its item: the sub-workflow's lock comes inside the parent's
replay, out of order. `BulkReplayBrokenById.cfg` takes the locks first but by id: a sub-workflow is
usually older than its parent, so this inverts the order a single start takes them in.

## Bounds and limits

Two bulk replays of two items and one single start over three workflows, one of which starts
another, every list of workflows. Every workflow is taken to have a run limit; one without takes no
lock and only removes waits. A rolled back item releases only what it took itself. The count of
running runs is left out. A definition changed while a replay runs, and a sub-workflow that only a
canary version names, are left out: they can still end in a deadlock, which answers 503 asking for a
retry. So can two starts of two parents that run the same two sub-workflows in opposite order.
