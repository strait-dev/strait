# ratelimit

Counts requests, concurrency slots and failed authentications in Redis for the HTTP API and the
gRPC worker plane.

## Interface

- `RedisRateLimiter`: fixed windows keyed by the caller.
  - `AllowOrLocal` is the general request limit. It never errors: while Redis does not answer it
    counts the window in this process.
  - `AllowStrict` is for audit export, audit verify and profiling. It returns an error when Redis
    does not answer, and the caller must refuse the request.
  - `Allow` admits the request when Redis does not answer.
- `RedisConcurrencyLimiter`: numbered slots with a TTL. Admits when Redis does not answer.
- `AuthLimiter`: failed-authentication counts and lockouts per address and scope. Reports not
  blocked when Redis does not answer.

A disabled limiter, or one with no client, admits everything.

## Hides

The Lua scripts, the key layout, and the local windows.

## Seams

None.

## Edges

Imports `redisadapter`. Imported by `api`, `api/grpc` and `cmd/strait`.

## Data

Redis keys only. No tables.

## How it works

1. A call names its `redisadapter.Use`, which sets its deadline and failure policy.
2. One script increments the window and sets its expiry.
3. On error the method applies its policy.

## Invariants and gotchas

- `AllowOrLocal` counts per node, so while Redis is away a cluster of N API nodes admits up to N
  times the limit. A sensitive limit must use `AllowStrict`.
- The local windows are bounded; past the bound, live windows are dropped and their keys start
  again.
- Local counts are not written back when Redis returns.

## Testing

`local_test.go` drives the local windows with a fake clock (`REST-165`). The integration tests run
the scripts against a real Redis. `internal/api` covers the failure policies (`REST-113`,
`REST-163`).

## Changing it

A new limit chooses `AllowStrict` or `AllowOrLocal` by what an unlimited caller could do, and says
so in the Redis outage table of `apps/docs/guides/deployment.mdx`.
