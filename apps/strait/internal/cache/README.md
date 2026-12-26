# cache

Two-level caching for reads that would otherwise hit PostgreSQL on every request: a local L1 in
each process, an optional shared L2 in Redis, and a bus that tells other nodes what changed.
`rest`, `workers`, `worker` and `pipelines` build tiers on it, and `cmd/strait` runs the bus.

## Interface

- `Tier[K, V]`: one cache. `Get` and `GetConsistent` read through to a loader;
  `Set` and `CompareAndSet` write by version; `FlushLocal` drops the L1.
- `Tier.QueueGet` and `GetConsistentVersionedPrefetched`: the L2 read of a key queued on a
  pipeline the caller sends with other reads, and the read that serves it. The tier serves the
  answer only when `GetConsistentVersioned` would have served the entry it read (not a barrier, not
  older than the minimum version or a floor); every other answer, or none, is read the ordinary way.
  `Tier.Prefetched` returns the value alone, under the same rules, for a cache with a loader of its own.
- `L2[K, V]` and `NewRedisL2`: the shared level. An L2 failure is never a caller's error: the
  loader runs instead.
- `Registry`: maps a bus namespace to a `NamespaceHandler`. `Handle` applies one message;
  `FlushLocal` flushes every handler.
- `Bus`: `PublishInvalidate`, `PublishUpdate`, `PublishInvalidations` (many entries in one round
  trip, in their order), and `Run`, which blocks until its context ends. Publish returns the
  publisher's error after recording the fail-open metric, so callers can log it or keep a barrier
  check from reporting success.
- `ProjectEntries`: removes a whole project's entries of one namespace from Redis and keeps older ones
  out (`ClearProject`), and indexes the entries by project (`Index`, `Unindex`).
- `LoadOnce`: one load for the callers that ask for a key while it runs, for caches outside a `Tier`.
  Its load stores what it read through `KeepLoaded`.
- `ErrCacheMiss`, `ErrStaleVersion`.

A handler registered with a `Registry` must flush everything it holds when `FlushLocal` runs.

## Hides

Singleflight, version barriers, TTL jitter, negative entries, and how a node recovers from a lost
bus connection.

## Seams

- `L2` is a real seam: Redis in production, fakes in tests.
- `NamespaceHandler` is a real seam: the tier handlers and `NamespaceHandlerFuncs`.
- `pubsub.Publisher` carries the bus.

## Edges

Imports `domain`, `pubsub`, `redisadapter` and `store` (whether a context holds a connection, and when its
transaction has committed). Imported by `rest`, `workers`, `apikeycache`, `worker`,
`pipelines` and `cmd/strait`.

## Data

No tables. Redis keys under the namespace of each L2, and one pub/sub channel,
`strait:cachebus:v1`.

## How it works

1. A read takes the L1 entry, else the L2 entry, else the loader.
2. A write bumps the L2 by version and publishes on the bus.
3. Every other node applies the message to its L1.
4. `Run` subscribes again whenever it has no subscription, and flushes the L1 each time messages
   may have been lost: after subscribing, after the connection was re-established, and after its
   queue overflowed.

## Invariants and gotchas

- The bus is Redis pub/sub, which keeps nothing for an absent subscriber. A flush is the only
  repair, so every path that can lose a message must end in one.
- A load that was running during a flush does not stay cached: it may have read the value that
  the lost message replaced. Anything that writes the L1 from a load goes through `storeLoaded`.
- The same race against a single invalidation is not covered: such a value stays until its TTL.
  `specs/redisadapter` shows the order of steps.
- While Redis is unreachable, a node serves its L1 until the TTL.
- A barrier that cannot be written is retried once, then replaced by deleting the L2 entry. When
  that fails too, `InvalidateThrough` and `StrongInvalidate` return the error and the tier keeps a
  floor for the key in this process (`floorSet`): it refuses any L2 entry older than the barrier
  until the entry's TTL ends. Other nodes can still serve the old L2 entry until its TTL, so a
  caller that revokes something (an API key) must not report success on that error. A caller that
  cannot refuse, such as a permission change, logs it, and the outbox relay finishes the job: the
  change committed a `cache.*` event, and `BarrierWriter` writes the same barrier to L2 for the
  relay until Redis takes it.
- `BarrierWriter` writes under the keys a `Tier` over `NewRedisL2` uses, `strait:cache:<namespace>:<key>`.
  A namespace it was not given a TTL for is skipped.
- `ProjectEntries` is the only code that clears a project: `rest` uses it for the server that changed a
  role, and the outbox relay for the same change, so a server that died before its clearing is
  repaired. A clearing leaves the barriers of single entries in place. When the index of a project
  is empty it looks through all of Redis, and a try that ran out of time is continued by the next.
- `TierConfig.L1TTL` keeps an entry in the process for less time than in L2, for a value whose change may be missed
  for a moment and no longer: the jobs of the executor.
- The API key and permission tiers of `rest` turn the L1 off when there is an L2, so a revocation
  there does not depend on the bus.
- A shared load runs on the context of the caller that started it. `LoadOnce` starts it again for
  the others when that caller gives up, so a canceled request fails only itself.
- A caller whose context carries an open transaction never waits for a load another caller started: that
  load may be waiting for one of the connections such callers hold, and when they hold them all neither
  side moves. On a miss it loads for itself, on its transaction (`LoadOnce`, and `Tier.Get` around the
  loads that otter shares). Any new way to share work in this package keeps to that rule.
- What a load reads on an open transaction may be a write of that transaction. It goes into the cache
  when the transaction commits, and not at all when it rolls back or when the tier was written or
  invalidated since the read. Until then only that transaction gets the value again (`store.RememberInTx`),
  so work that asks for one key many times, such as an event that resumes many runs, reads it once.
- A queued read bypasses the singleflight of `GetConsistentVersioned`: sharing a read made before a
  caller started could hand it an entry older than a revocation it already saw.
- `strait_cachebus_flushes_total` counts flushes by reason.

## Testing

Fake L2s and publishers, and miniredis behind `testutil/netfault` for outages. Scenario IDs are
`EVT-260` and `EVT-264` for the bus. The model is `specs/redisadapter`.

## Changing it

A new local cache fed by the bus registers a handler with a `FlushLocal`. A change to when the bus
flushes changes `specs/redisadapter`.
