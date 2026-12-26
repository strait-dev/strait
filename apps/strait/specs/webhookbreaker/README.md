# Webhook circuit breaker model

`WebhookBreaker.tla` models the breaker of one endpoint on several nodes. Each node counts its own
failures; only the fact that a breaker is open is shared. After the open period a node lets one
probe through, and the probe's outcome closes the breaker or opens it again.

```sh
cd apps/strait
everystate -workers auto -config specs/webhookbreaker/WebhookBreaker.cfg specs/webhookbreaker/WebhookBreaker.tla
```

## Promises

| Property | Meaning |
|---|---|
| `OneProbe` | a node has at most one probe out |
| `NoBurstOnReopen` | the end of the open period does not release every waiting delivery at once |
| `ClosesAfterRecovery` | once the endpoint recovers, every node ends closed |

## Configurations

| File | Mutation | Result |
|---|---|---|
| `WebhookBreaker.cfg` | the design | holds, 4,532 distinct states |
| `WebhookBreakerBroken.cfg` | no half-open state: the breaker just closes | several requests hit the endpoint before any answers |
| `WebhookBreakerBrokenStuckProbe.cfg` | a probe that ends with a 429, or without a call, keeps the probe slot | the node never probes again |

## Bounds

2 nodes, 2 requests in flight each, threshold 2, 3 endpoint failures before it recovers for good,
2 neutral outcomes.

## What each action stands for

| Action | Code |
|---|---|
| `Sync` | `RedisWebhookCircuitBreaker.Sync`, `internal/webhook/circuit_breaker.go`; the shared flag is in `breaker_redis.go` |
| `OpenElapses`, `Send` | `CanDeliver` |
| `Fail`, `Succeed`, `Say` | `RecordFailure`; `RecordSuccess`, or `Reachable` for another answer below 500; `Release` |

`Succeed` stands for `Reachable` only in a half-open breaker, which both close. `Reachable` leaves a closed breaker's count and an open breaker alone, where `RecordSuccess` clears the count and closes the breaker; the properties do not depend on the count after an answer.
| `SharedExpires` | the expiry of the shared key |

## Left out

The failure window (every counted failure is recent); the probe's deadline, which frees the slot of
a probe that never reports and is a second guard behind `Release`; a Redis outage, in which the
shared flag is simply never seen. The code does not tag which request is the probe: a request still
open from before the breaker opened that reports during half-open counts as the probe. Requests end
within 15 seconds and the open period is a minute, so this needs an open state learned late.
