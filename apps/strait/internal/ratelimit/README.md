# ratelimit

Counts requests and failed authentications in Redis for the HTTP API and the
gRPC worker plane.

## Interface

- `RedisRateLimiter`: fixed windows keyed by the caller.
  - `AllowOrLocal` is the general request limit. It admits from a slice of the window this node
    leased, so most requests make no round trip. It never errors: once a slice is needed and Redis
    does not answer, it counts the window in this process.
  - `AllowStrict` is for audit export, audit verify and profiling. Every call is counted in Redis.
    It returns an error when Redis does not answer, and the caller must refuse the request.
  - `Allow` admits the request when Redis does not answer.
  - `TakeToken` is a token bucket with a rate and a burst, for limits per second. It returns what is left, or
    how long until the next token. Every call is one script in Redis. While Redis does not answer, or
    without one, the bucket is this process's own.
- `AuthLimiter`: failed-authentication counts and lockouts per address and scope. When Redis does
  not answer it counts and locks out in this process with the same thresholds (bounded, and a lockout
  is never evicted for a new address; when every slot is a live lockout a new address is not stored),
  so an outage does not switch the lockout off. The limit is
  then per replica. After Redis answers again, the next lockout command sends the entries it
  holds to Redis (`authMergeScript`: the larger count and the longer lockout, never a lower one, so
  merging twice or from several replicas changes nothing), at most 100 entries a second with the
  lockouts first. Each fallback step adds to `strait_auth_lockout_fallback_total` and each merge to
  `strait_auth_lockout_merge_total`.
  A request that authenticates asks `CheckScoped` (or `ratelimit.Check` for an interface that has
  only the three older calls): one pipeline reads the lockout (`PTTL`) and the failure counter
  (`GET`). The success then calls `SucceedScoped`, which sends the `DEL` of the counter only when the
  check found one, in Redis or in this process, or could not ask Redis; a clean address costs one
  round trip, not two. A failure counted after the check stays until its window ends, where the
  `DEL` would have erased it. `strait_auth_lockout_reset_total{outcome}` counts the `DEL`s sent and
  skipped.
  The reads of `CheckScoped` can ride in a pipeline the caller sends with other reads:
  `Pipeline` returns it with a context that names the lockout's Redis use, so every command in
  it has the lockout's deadline and breaker, `QueueCheck` adds the two reads, and
  `QueuedCheck.Resolve` answers from them as `CheckScoped` does, including the fallback when the
  pipeline failed. The API key path uses this to read the lockout, the key and the quota in one
  round trip (`docs/cache-strong-consistency.md`).

A disabled limiter, or one with no client, admits everything, except `TakeToken`.

## Hides

The Lua scripts, the key layout, the leased slices, and the local windows.

## Seams

None.

## Edges

Imports `redisadapter`. Imported by `access`, `rest`, `workers` and `cmd/strait`.

## Data

Redis keys only. No tables. Metrics: `strait_ratelimit_leases_total{outcome}` and
`strait_ratelimit_lease_items`.

## How it works

1. A call names its `redisadapter.Use`, which sets its deadline and failure policy.
2. One script counts the request (`AllowStrict`, `Allow`), or counts a slice for this node
   (`AllowOrLocal`). Scripts are sent by hash, with the text only when Redis does not know it.
3. A slice starts at one request and doubles each time it runs out in the same window, up to a
   tenth of what is left and at most 1000. One call per key is in flight; other requests of that key
   wait for it. A window with nothing left is refused from memory until it ends.
4. A node that has held a slice for a second asks Redis again before it spends more of it. While
   the slice's window is still the open one nothing more is counted; otherwise the slice is dropped
   and a new one leased. A window is named by the expiry time of its key.
5. On error the method applies its policy.

## Invariants and gotchas

- Redis counts a slice before any of it is used, and a node spends it only until the window ends,
  timed from before the call was sent. So a window admits at most the limit while Redis keeps the
  key. The model is [specs/ratelease](../../specs/ratelease/README.md).
- A key can end early: Redis loses it, or its clock jumps forward. No node can tell without asking,
  so for up to a second more a node may spend its slice of the old window: at most one extra slice
  per node. A slice that cannot be confirmed is not spent.
- A key that gets less than one request a second on a node is therefore a round trip per request.
- The script needs `PEXPIRETIME` and `PEXPIRE ... NX` (Redis 7).
- A slice a node does not use is not given back, so with several nodes a request can be refused
  short of the limit.
- A sensitive limit must not be leased: a slice would keep admitting after Redis stopped answering.
- `AllowOrLocal` counts per node, so while Redis is away a cluster of N API nodes admits up to N
  times the limit. A sensitive limit must use `AllowStrict`.
- The local windows are bounded; past the bound, live windows are dropped and their keys start
  again.
- Local counts are not written back when Redis returns. Until the local window of a key ends, a request must pass
  both it and Redis (`allowLive`), so a node that used up a limit alone does not get it again at the return, and that
  key sends Redis nothing. A request takes no lock for this unless some local window is still open.
- A failed call resets the size of the next slice to one. Otherwise an outage would grow it, and every node would
  take a large slice of every window at the return. `TakeToken` does not carry its local bucket over: a key gets at
  most one more burst.

## Testing

`local_test.go` drives the local windows with a fake clock (`REST-165`), and `outage_test.go` the return of Redis
(`REST-113`). `lease_test.go` and
`lease_redis_test.go` cover the slices (`REST-174` to `REST-179`), and `lease_confirm_test.go`
the confirmations (`REST-185` to `REST-187`). The integration tests run the scripts against a real
Redis and hold `BenchmarkGeneralRateLimit`. `internal/rest` covers the failure policies
(`REST-113`, `REST-163`).

## Changing it

A new limit chooses `AllowStrict` or `AllowOrLocal` by what an unlimited caller could do, and says
so in the Redis outage table of `apps/docs/guides/deployment.mdx`.
