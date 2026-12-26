# Queue route setup

Several processes that meet a queue for the first time set it up at the same moment. The promise:
none of them fails, and each one that finishes can send to and read from its queue. A failure here
is a trigger that answers 500.

| Action | Stands for |
|---|---|
| `RouteLook`, `RouteInsert` | the `INSERT INTO strait_pgque_routes ... ON CONFLICT DO NOTHING` in `queue.PgQueQueue.ensureRoute`. The two steps are Postgres checking the arbiter index and then writing the row; with only `route_key` as arbiter, a concurrent insert of the same row raises on the `queue_name` index instead. |
| `CreateQueue` | `pgQueClient.createQueue`: `pgque.create_queue` behind an advisory lock keyed by queue name |
| `Lock`, `ConsumerLook`, `ConsumerInsert` | `pgQueClient.registerConsumer`: one statement that takes an advisory lock keyed by consumer name and then runs `pgque.register_consumer`, which looks for the consumer, inserts it, and subscribes it to the queue |

`QueueRoute.cfg` passes. Each broken configuration fails with `NoProcessFails`:

- `QueueRouteBroken`: the route insert names `route_key` as its only arbiter.
- `QueueRouteBrokenQueueLock`: the consumer is registered under the queue's lock, which two
  queues that share a consumer name do not share.
- `QueueRouteBrokenNoLock`: the consumer is registered with no lock.

Bounds: three processes, two queues, one consumer name. Left out: `set_queue_config`, ticks, and
the per-process route cache, which only removes repeats.

```sh
cd apps/strait && make specs
```
