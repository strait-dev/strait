# Cron shards

The schedule leader fires with several workers at once (`CRON_FIRE_WORKERS`, default 3). Each
worker reads a batch of due schedules, takes the admission lock of every project in the batch, locks the rows,
counts and inserts runs against the project's quota, and commits. A worker takes only the
schedules of its own shard (`store.TakeDueScheduleShard`): the shard of a project is a function of
its id, so two workers never hold, or ask for, the same project's lock.

What the model checks, with 2 workers, 2 projects, 4 schedules and a quota of 1:

- `CronShards.cfg`: with shards and locks taken in key order, no project goes over its quota, no
  schedule is fired twice and no worker ever waits for a lock another worker holds.
- `CronShardsUnsharded.cfg`: the same safety without shards. The quota and the single fire per
  schedule do not depend on sharding: they come from the row locks and the admission lock. Shards
  buy throughput, not correctness.
- `CronShardsBroken.cfg`: without shards two workers want one project's lock and one waits
  (`NoWorkerWaits` fails). This is the contention the shards remove.
- `CronShardsUnorderedBroken.cfg`: without shards and without taking locks in key order, two
  workers whose batches span both projects deadlock. `store.LockProjectsAdmission` sorts the keys,
  which is why a batch of several projects cannot deadlock with another.

## What each action stands for

| Action | Code |
|---|---|
| `Take` | `store.TakeDueScheduleShard` picks the due rows of the worker's shard |
| `Lock` | `store.LockProjectsAdmission` takes one project's admission lock, in key order; the rows are locked `FOR UPDATE` after it ([schedule-locks](../schedule-locks/README.md)) |
| `Fire` | `fireJobsInTx`: claim, count under the locks, insert the runs that fit |
| `Commit` | the fire transaction commits: schedules move on, locks and rows are released |

## Assumptions

- A take of a row another transaction holds waits for that transaction, and the row is no longer
  due after it commits, so the model lets a worker take only rows nobody holds.
- API triggers and the debounce poller take one project lock, in the same key order, and are
  covered with the quota in `specs/admission`.
- The shard of a project is fixed while a leader leads. Another leader may use another worker
  count, but two leaders never overlap, because the leader lock excludes them.
