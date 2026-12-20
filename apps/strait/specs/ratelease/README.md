# Rate lease: node-local slices of a Redis window

`RateLease.tla` checks the general request limit: one key counted in a fixed window in Redis, and
API nodes that each lease a slice of it and admit requests from the slice without a round trip.
A node asks Redis again before it spends a slice it has held for a while, because a key can end
early: Redis loses it, or its clock jumps forward.

## Promises

| Property | Meaning |
|---|---|
| `NeverOverLimit` | while Redis keeps the key, no window lets through more than the limit |
| `NeverOverByMoreThanASliceANode` | even when a key ends early, a window lets through at most the limit plus one slice per node |
| `NeverMoreThanTheLimitPerWindow` | in all, no more is let through than the limit for every window Redis opened |
| `NeverSpentLongAfterItsWindow` | a slice of a window that ended early is spent for at most the confirmation interval more |

## What each action stands for

| Action | Code |
|---|---|
| `Spend` | `ratelimit.leases.take` admitting from the tokens it holds |
| `Send` | `ratelimit.leases.take` starting the one call of a key, for a new slice or to confirm the one held |
| `Execute` | `leaseScript`, run by `ratelimit.RedisRateLimiter.askLease`: it keeps the held slice, or counts a new one and the asking request |
| `Reply`, `LoseReply` | `leases.fetch` storing the answer; the call missing its `redisadapter` deadline |
| `Tick` | the Redis key expiring, and a node's lease and confirmation running out |
| `Forget` | Redis restarting without persistence, failing over or evicting the key, or its clock jumping forward past the key's expiry |

## Design points the broken configurations hold in place

| Configuration | Mistake | Result |
|---|---|---|
| `RateLeaseBroken` | a lease lasts the TTL counted from when the reply arrived, in a window shorter than the confirmation interval | a slice is spent in the next window |
| `RateLeaseBrokenNoReserve` | Redis counts requests as they come instead of the whole slice up front | every node can spend the same budget |
| `RateLeaseBrokenNoConfirm` | a node spends its slice until the window's expected end without asking | a slice of a key that ended early is spent long after |
| `RateLeaseBrokenAnyWindow` | the script keeps a held slice whenever there is a key, whichever window it is | the same |

`RateLeaseFindingForgottenKey` shows what is left: until a node asks again, it holds a slice of a
key that ended early, so the next window can exceed the limit. Closing that would take a round trip
per request.

## Bounds and what is left out

Two nodes, a limit of 4, slices up to 3, a key living 2 ticks, a confirmation interval of 1, and
5 ticks (4 with one early end). The promises also passed, when last changed, with 5 ticks and two
early ends, and with three nodes and slices up to 2.

Any slice size up to the cap is tried, so the sizing policy is not part of the proof. Windows have
unique names in the model; the code names one by the expiry time of its key, which two windows of a
key would share only if one began and ended early within the same millisecond. Left out: Redis and
node clocks running at different rates, and the local fallback a node counts on its own while Redis
does not answer (each node then admits up to the limit by itself). When Redis answers again that count only refuses
more requests until its window ends, so what a slice admits stays a subset of what is modeled here.

## Run

```sh
cd apps/strait && make specs
```
