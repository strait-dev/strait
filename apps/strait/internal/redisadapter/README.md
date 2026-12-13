# redisadapter

Bounds what a Redis failure costs the rest of the server. It is a go-redis hook added once to the
shared client in `cmd/strait`, so every command gets a deadline and a circuit breaker. Callers name
why they call Redis, and that name carries what they do when it does not answer.

## Interface

- `New(Config) *Adapter`, added with `client.AddHook`. Zero config fields take the `Default*`
  constants; the server sets them from `REDIS_CALL_TIMEOUT`, `REDIS_GUARDED_CALL_TIMEOUT`,
  `REDIS_BREAKER_FAILURES` and `REDIS_BREAKER_COOLDOWN`. The patient deadline is
  `REDIS_READ_TIMEOUT`.
- `With(ctx, use)` names the use of the commands sent with that context. Put it on the context
  handed to the Redis call, never on a request context that travels further.
- `Config.Connections` is the size of the client's pool. A command waits for one of them before its
  deadline begins, and for as long as that deadline at most.
- `ErrUnavailable` is the error of a command the open breaker did not send.
- `ErrBusy` is the error of a command that found no free connection in time. It was not sent.
- `Adapter.State(use)` is `StateClosed`, `StateHalfOpen` or `StateOpen`.

The client must set `ContextTimeoutEnabled` (`pubsub.NewRedisClient` does), or a deadline does not
bound the socket and a hung Redis holds the command for the read timeout.

| Use | Policy | Deadline | Breaker |
|---|---|---|---|
| `RateLimit` | local fallback | call | gated |
| `SensitiveRateLimit` | fail closed | guarded | gated |
| `AuthLockout` | fail open | patient | gated |
| `ConcurrencyLimit` | fail open | call | gated |
| `ConnectionLimit` | fail closed | guarded | gated, one connection kept |
| `Cache` | fail open | call | gated |
| `CacheInvalidate` | fail open | patient | never skipped |
| `CacheIndex` | fail open | call | never skipped |
| `Publish` | fail open | call | gated |
| `BackgroundPublish` | fail open | guarded | gated, its own |
| `ControlPublish` | fail open | patient | never skipped |
| `WebhookBreaker` | fail open | call | gated |
| `Subscribe` | caller | guarded | never skipped |
| none named | caller | guarded | gated |

## Hides

The breaker library, the half-open probe, and the handshake commands go-redis sends through its
hooks.

## Seams

`redis.Hook` is the only seam. It has one adapter, so it is hypothetical.

## Edges

Imports no other internal package. Imported by `cache`, `pubsub`, `ratelimit`, `usage`, `webhook`,
`api` and `cmd/strait`.

## Data

None.

## How it works

1. The hook reads the use from the context.
2. Unless the use is never skipped, it takes a permit from the breaker of the use's deadline class,
   or fails with `ErrUnavailable`.
3. It waits for a free connection, for the class's deadline at most, or fails with `ErrBusy`. The
   breaker is not told of the wait. A breaker that opened meanwhile still refuses the command.
4. It sends the command under the class's deadline, which begins now.
5. A value or an error reply from Redis is a success. No answer is a failure. A caller that cancelled
   is neither.

## Invariants and gotchas

- The adapter does not carry out a policy. A caller that ignores the error of a fail-closed use
  fails open.
- A wait for a connection is our own line and says nothing about Redis. When it counted against the
  deadline, a storm of calls opened the breaker in front of an idle Redis and everything was refused.
- One connection is kept for `ConnectionLimit`, which fails closed. `usage` sends one reservation call
  at a time, so the other calls that come with a storm of connects cannot refuse a worker.
- A probe of a half-open breaker and `Subscribe` do not wait in the line.
- Each deadline class has its own breaker, so a Redis that is slower than the call deadline but
  alive keeps serving the slower calls.
- A security control that fails open, an invalidation and a control signal keep the read timeout.
  A shorter one would drop them on a Redis that is only slow. A hung Redis therefore holds the
  requests already waiting on the lockout for that long, until its breaker opens.
- The half-open probe is detached from its caller's cancellation. Its result is the only thing that
  moves a half-open breaker, and `specs/redisadapter` shows the breaker staying shut without this.
- go-redis sends the handshake of a new connection through the hooks with the command's context.
  The adapter marks that context so the handshake is not gated a second time; otherwise the probe's
  own handshake is refused and the breaker never closes.
- Skipping an invalidation would keep serving a revoked key or a removed permission after Redis
  returns, which is why `CacheInvalidate` and `CacheIndex` ignore the breaker.
- A blocking command (`BLPOP`, `XREAD BLOCK`) would be cut off at the deadline. None is used.

## Testing

`adapter_test.go` runs a real client against `miniredis` behind `testutil/netfault`, which refuses
or blackholes the connection. Scenario IDs are `REST-160` to `REST-164`, `REST-173`,
`REST-490` and `REST-491`.

## Changing it

A new use of Redis gets its own `Use` and a row in the table above and in the Redis outage table of
the deployment guide (`apps/docs/guides/deployment.mdx`).
