# Bulk replay of workflow runs

## Promise

Two bulk replays never deadlock on the run limit locks of their workflows, whatever order they
name their runs in.

## What each action stands for

| Action | Code |
|---|---|
| `Init` | `api.handleBulkReplayWorkflowRuns` takes its items in the order of `api.replayOrder`: by workflow id |
| `Start` | `api.runItem` runs `api.retryWorkflowRun` on a savepoint; `store.CreateWorkflowRunBootstrap` takes the workflow's run limit lock for a workflow with a limit, and the request transaction keeps it |
| `Refuse` | the workflow is at `max_concurrent_runs`: the item's savepoint rolls back |
| `Wait` | `pg_advisory_xact_lock` waits for the transaction that holds the workflow's lock |
| `Detect` | Postgres deadlock detection: SQLSTATE 40P01 fails one waiting item |
| `Commit` | `api.rlsTxMiddleware` commits the request transaction, which releases every lock |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/bulk-replay
everystate BulkReplay.tla                                 # exit 0
everystate -config BulkReplayBroken.cfg BulkReplay.tla    # exit 12, NoDeadlock
```

`BulkReplayBroken.cfg` takes the items in the order of the request: two replays that name two
workflows in opposite order deadlock about once per item.

## Bounds and limits

Two bulk replays of three items and one single start over three workflows, every list of
workflows. Every workflow is taken to have a run limit; one without takes no lock and only removes
waits. The count of running runs itself is left out. A wait longer than the lock timeout fails the
item with a retry and is left out too.
