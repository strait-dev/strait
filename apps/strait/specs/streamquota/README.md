# Stream quota: one stream, two limits

`StreamQuota.tla` checks the count of worker streams against the limit of the project and the limit of
the API key. Each limit is a Redis set of leases, shared by every gateway.

## Promises

| Property | Meaning |
|---|---|
| `SlotsWithinLimits` | no order of connects, renewals and lapses fills a set past its limit |
| `SetsAgree` | a stream is in both sets or in neither, so a refusal by one limit takes no room in the other |
| `OpenHoldsASlot` | while Redis has always answered, every open stream is counted |
| `OutageClosesNoStream` | an outage by itself ends no stream |

## What each action stands for

All are `usage.ConnectionLimiter`.

| Action | Code |
|---|---|
| `Reserve` | `ReserveConnection`: `reserveScript` removes lapsed leases, checks both sets and adds to both |
| `Renew` | `RenewConnections`: the same script, where a lease still held takes no room |
| `Release` | `Release` of the `WorkerConnection`, which Redis may miss |
| `Crash` | a gateway that dies and gives nothing back |
| `Lapse` | a lease that ran out because nobody renewed it |
| `Outage` | Redis going away and coming back |

## Design points the broken configurations hold in place

| Configuration | Mistake | Result |
|---|---|---|
| `StreamQuotaBroken` | check the limits and take the slots in two calls | two streams take the last slot |
| `StreamQuotaBrokenCloseOnOutage` | close a stream whose lease lapsed while Redis was away | an outage closes every stream |

## Bounds and what is left out

Four streams, three of them on one key, a project limit of 3 and a key limit of 2. After an outage the
open streams can be more than the limit until each has renewed: a renewal that finds no room ends its
stream. The model is of the built-in limits. A limit the operator configured follows
[connlease](../connlease/README.md) instead, and does close a stream that cannot be renewed for a whole
lease.

## Run

```sh
cd apps/strait && make specs
```
