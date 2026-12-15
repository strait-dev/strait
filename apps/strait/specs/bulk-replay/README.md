# Bulk replay of pipeline runs

## Promise

Two bulk replays, or a bulk replay and a start of one pipeline, never deadlock on the run limit
locks of their pipelines and sub-pipelines, whatever order they name their runs in.

## What each action stands for

| Action | Code |
|---|---|
| `Init` | `api.lockReplayRunLimits` takes the run limit lock of every pipeline the request may start a run of, its sub-pipelines included, with `store.LockPipelineRunLimits`: a pipeline before its sub-pipelines, ties by id. Then `api.handleBulkReplayPipelineRuns` takes its items in the order of `api.replayOrder` |
| `Take` | `pg_advisory_xact_lock`: up front, and again in `store.CreatePipelineRunBootstrap` for the replay and for each sub-pipeline it starts |
| `Commit` | `api.rlsTxMiddleware` commits the request transaction, which releases every lock |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/bulk-replay
everystate BulkReplay.tla                                    # exit 0
everystate -config BulkReplayBroken.cfg BulkReplay.tla       # exit 12, NoDeadlock
everystate -config BulkReplayBrokenById.cfg BulkReplay.tla   # exit 12, NoDeadlock
```

`BulkReplayBroken.cfg` takes each lock at its item: the sub-pipeline's lock comes inside the parent's
replay, out of order. `BulkReplayBrokenById.cfg` takes the locks first but by id: a sub-pipeline is
usually older than its parent, so this inverts the order a single start takes them in.

## Bounds and limits

Two bulk replays of two items and one single start over three pipelines, one of which starts
another, every list of pipelines. Every pipeline is taken to have a run limit; one without takes no
lock and only removes waits. A rolled back item releases only what it took itself. The count of
running runs is left out. A definition changed while a replay runs, and a sub-pipeline that only a
canary version names, are left out: they can still end in a deadlock, which answers 503 asking for a
retry. So can two starts of two parents that run the same two sub-pipelines in opposite order.
