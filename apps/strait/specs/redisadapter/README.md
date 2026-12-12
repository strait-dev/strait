# Redis adapter: resubscribe and breaker

`RedisAdapter.tla` checks the two protocols of the Redis adapter, one at a time (`Part`).

- **bus**: one node's pattern subscription and one key of its in-process cache. Connections break,
  messages published meanwhile are lost, the subscription is supervised, a full ring drops, and
  loads run across all of it.
- **breaker**: Redis fails and recovers behind a breaker with one half-open probe.

## Promises

| Property | Meaning |
|---|---|
| `NoSilentLoss` | once the node believes it is coherent again, no entry is older than a message that never arrived: it flushed, or it still knows it has to |
| `AlwaysResubscribes` | the subscription comes back and the owed flush happens |
| `AlwaysHalfOpens`, `NeverStuckHalfOpen`, `EventuallyCloses` | an open breaker always probes, a probe always ends, and a healthy Redis ends with a closed breaker |

## What each action stands for

| Action | Code |
|---|---|
| `Publish` | `cache.Bus.PublishInvalidate`; the ring drop is `pubsub.ring.push` |
| `ConnectionBreaks`, `Notice` | `pubsub.patternConn.receive` returning an error or missing its pong |
| `Subscribe` | `pubsub.patternConn.supervise`: subscribe, wait for confirmations, signal a gap |
| `Flush` | `cache.Bus.Run` after subscribing and `cache.Bus.consume` on a gap signal, both through `cache.Registry.FlushLocal` |
| `Deliver` | `cache.Registry.Handle` |
| `StartLoad`, `FinishLoad` | `cache.Tier` loading on a miss and storing in L1 |
| `Call`, `StartProbe`, `ProbeAnswers` | the `redisadapter.Adapter` command hook |

## Design points the broken configurations hold in place

| Configuration | Mistake | Result |
|---|---|---|
| `RedisAdapterBroken` | the client library reconnects on its own and nobody is told | stale entry |
| `RedisAdapterBrokenFlushFirst` | flush when the connection drops instead of after the new subscription is confirmed | stale entry |
| `RedisAdapterBrokenSilentDrop` | a full ring drops an invalidation without flushing | stale entry |
| `RedisAdapterBrokenLoadAcrossFlush` | a load that started before a flush stores its value after it | stale entry |
| `RedisAdapterBrokenUnsupervised` | subscribe once, as the cache bus used to | never coherent again |
| `RedisAdapterBrokenProbe` | a canceled probe returns no result | breaker stuck half-open |
| `RedisAdapterBrokenProbeCancel` | the probe runs on the caller's context, and callers keep canceling | breaker never closes |

## Finding

`RedisAdapterFindingLoadAcrossInvalidation`: an ordinary invalidation (no outage involved) that
arrives while a load is running is applied to an empty slot, and the load then stores the old
value. The entry stays stale until its TTL. This predates the adapter and is not changed here;
`RedisAdapterFixedLoadAcrossInvalidation` shows the guard that would close it (the load does not
store when an invalidation arrived while it ran).

## Bounds and what is left out

Three versions, two connection losses or outages, a ring of one, a breaker threshold of two. The
bus part also passes at four versions, three losses and a ring of two.

Left out: TTL expiry (it only shortens staleness), more than one node (each node subscribes and
flushes on its own), the Redis L2 cache, and message reordering (one connection delivers in
publish order).

## Run

```sh
cd apps/strait && make specs
```
