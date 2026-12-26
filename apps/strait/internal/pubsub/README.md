# pubsub

Carries live updates, worker control signals and cache invalidations between nodes over Redis
pub/sub. `rest`, `workers`, `cache` and `events` publish and subscribe through it, and
`cmd/strait` builds it.

## Interface

- `Publisher`: `Publish`, `PublishBatch`, `Subscribe`, `Close`.
- `Subscription`: `Ch` delivers the messages of one channel and closes when the subscription is
  closed, its context ends, or the publisher closes. `Reconnected` and `Overflowed` report lost
  messages.
- `RedisPublisher`: the production adapter. `Subscribe` returns once Redis has confirmed the
  subscription, and fails when it cannot be established. `WithTaskHook` gives its receive loops the
  hook of the process, which counts a loop that failed.

A closed `Ch` is not a message. A subscriber whose state depends on seeing every message must act on
both gap signals.

## Hides

How many Redis connections exist, reconnecting, and routing a message to subscribers.

## Seams

`Publisher` is a real seam: Redis in production, fakes in tests.

## Edges

Imports `redisadapter` and `telemetry`. Imported by `rest`, `workers`, `cache`, `events` and `cmd/strait`.

## Data

No tables. The channel names are owned by the publishing modules.

## How it works

1. The first subscriber of a group starts its pattern subscription: `control` for revocations,
   disconnects and the cache bus, `data` for everything else. A channel that no pattern covers gets
   its own connection, which ends with its last subscriber.
2. A received message goes to the ring of each subscriber of its channel.
3. A quiet connection is pinged. One that fails or does not answer is replaced, and its
   subscribers receive `Reconnected` once the new subscription is confirmed.

## Invariants and gotchas

- A new channel family belongs in `controlPatterns` or `dataPatterns`, and matches one pattern at
  most: Redis delivers a message once for every pattern it matches.
- Every node receives every message of both groups, whether or not it has a subscriber for it.
- Every subscriber of a channel is handed the same slice. It is read-only: a subscriber that
  changes it changes it for the others.
- One goroutine routes a connection's messages, under a read lock. A 100-subscriber channel costs it
  about 20 microseconds a message (`BenchmarkRouteToAProjectOfSubscribers`), a few million deliveries
  a second, and opening and closing streams at full speed slows it by less than 2x
  (`BenchmarkRouteWhileSubscribersChurn`). That is far above what one node's sockets take, so the
  subscriber map is not sharded; measure before changing it.
- A full ring drops its oldest message and signals `Overflowed`. Publishing never waits for a
  reader.
- go-redis reconnects a subscription by itself and says nothing about what was lost, so a
  connection that fails is closed and replaced here.
- `strait_pubsub_subscription_up`, `strait_pubsub_resubscribes_total` and
  `strait_pubsub_ring_dropped_total` report it.

## Testing

miniredis, with `testutil/netfault` for outages, and integration tests against Redis. Scenario IDs
are `EVT-261` to `EVT-263`. The model is `specs/redisadapter`.

## Changing it

A change to when a gap is signalled changes `specs/redisadapter`, `cache.Bus`, the worker stream
listeners in `workers` and the SSE handlers in `rest`.
