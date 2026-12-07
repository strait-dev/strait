# Rate lease: node-local slices of a Redis window

`RateLease.tla` checks the general request limit: one key counted in a fixed window in Redis, and
API nodes that each lease a slice of it and admit requests from the slice without a round trip.

## Promises

| Property | Meaning |
|---|---|
| `NeverOverLimit` | while Redis keeps the key, no window lets through more than the limit |
| `NeverOverByMoreThanASliceANode` | even when Redis loses the key, a window lets through at most the limit plus one slice per node |

## What each action stands for

| Action | Code |
|---|---|
| `Spend` | `ratelimit.leases.take` admitting from the tokens it holds |
| `Send` | `ratelimit.leases.take` starting the one refill of a key |
| `Execute` | `leaseScript`, run by `ratelimit.RedisRateLimiter.askLease`; it counts the asking request |
| `Reply`, `LoseReply` | `leases.take` storing the slice; the call missing its `redisadapter` deadline |
| `Tick` | the Redis key expiring, and a node's lease running out |
| `Forget` | Redis restarting without persistence, failing over, or evicting the key |

## Design points the broken configurations hold in place

| Configuration | Mistake | Result |
|---|---|---|
| `RateLeaseBroken` | a lease lasts the TTL counted from when the reply arrived | a slice is spent in the next window |
| `RateLeaseBrokenNoReserve` | Redis counts requests as they come instead of the whole slice up front | every node can spend the same budget |

`RateLeaseFindingForgottenKey` shows why the second promise is needed: after Redis loses a key,
nodes still hold slices of the old one, so the first window can exceed the limit.

## Bounds and what is left out

Two nodes, a limit of 4, slices up to 3, a key living 2 of 5 ticks, and up to two lost keys. Both
promises also pass with three nodes (one lost key).

Any slice size up to the cap is tried, so the sizing policy is not part of the proof. Left out:
Redis and node clocks running at different rates, and the local fallback a node counts on its own
while Redis does not answer (each node then admits up to the limit by itself).

## Run

```sh
cd apps/strait && make specs
```
