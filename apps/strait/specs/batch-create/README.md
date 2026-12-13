# Batch create

## Promise

Two batch creates never deadlock, whatever order they send their slugs in and whichever of their
jobs have a cron expression: each slug is stored once, and every other item for it is refused as a
slug conflict. A job that chains to another job of its batch is stored only with it.

## What each action stands for

| Action | Code |
|---|---|
| `Init` | `api.handleBatchCreateJobs` runs `api.prepareJob` for every item first, which holds nothing, and then inserts in the order of `api.batchInsertOrder`: by project and slug |
| `Lock` | `api.lockBatchLimits` takes every limit lock of the batch before the first insert (`usage.Service.LockCreate`): by project, jobs then cron schedules, and then the `max_jobs` setting (`store.LockJobCreate`) |
| `Insert` | `api.insertJob` inside the item's savepoint inserts a free slug and the request transaction keeps it |
| `Conflict` | the insert meets a stored slug: unique violation, the item's savepoint rolls back |
| `Wait` | the unique index of `jobs (project_id, slug)` makes an insert wait for the transaction that holds the slug; an advisory lock waits for its holder |
| `Detect` | Postgres deadlock detection: SQLSTATE 40P01 fails one waiting insert, its savepoint rolls back, the transaction keeps its earlier slugs |
| `Redo`, `Skip` | `api.storeBatch`: the inserts of a batch with chains between its jobs share a savepoint. A pass that stored a source without its target rolls it back and runs again with the source failed |
| `Commit` | `api.rlsTxMiddleware` commits the request transaction |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/batch-create
everystate BatchCreate.tla                                          # exit 0
everystate -config BatchCreateChains.cfg BatchCreate.tla            # exit 0
everystate -config BatchCreateBroken.cfg BatchCreate.tla            # exit 12, NoDeadlock
everystate -config BatchCreateBrokenLocks.cfg BatchCreate.tla       # exit 12, NoDeadlock
everystate -config BatchCreateChainsBroken.cfg BatchCreate.tla      # exit 12, ChainedTogether
```

`BatchCreateBroken.cfg` inserts in the order of the request: two batches with the same slugs in
different orders deadlock once per item, and the victim's item asks for a retry.
`BatchCreateBrokenLocks.cfg` takes the cron lock at the first cron job, between two inserts.
`BatchCreateChainsBroken.cfg` keeps a source whose target failed.

## Bounds and limits

Two batches and one single create over three slugs, every non-empty set of slugs and every order of
it in each batch, with at most one cron job each, or with one batch chaining up to two pairs. The
jobs limit locks (the configured limit and `max_jobs`) are taken beside the cron lock, before the first
insert, and are left out. A single
create holds one slug, so the order it takes its locks in cannot close a cycle with itself. A wait
longer than the lock timeout answers a retry and is left out too. A batch without a request
transaction (an internal caller that names no project) commits each item on its own and holds
nothing between items.
