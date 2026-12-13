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
| `GoneHoldsNoSlot` | a stream that is gone holds no slot, unless its gateway died, the answer was lost or Redis missed the return; then the lease ends it |

## What each action stands for

All are `usage.ConnectionLimiter` and its `slotLine`. The streams that wait at the same moment share one
call to Redis. The model has no call: the script admits the streams of a call one by one, so it lets other
gateways come between them, which allows more orders than the code does.

| Action | Code |
|---|---|
| `Ask` | `ReserveConnection` joined the line and `slotLine.next` put it in the next call |
| `Reserve` | `carry` runs `reserveScript`, which removes lapsed leases, checks both sets and adds to both |
| `Unanswered` | a call without an answer: `slotLine.settle` refuses its streams, and those in line when it began |
| `AnswerLost` | the script ran and its answer did not arrive; the stream is refused and the lease ends the slot |
| `Leave` | the context of a caller ends while it waits: `slotLine.leave` |
| `GiveBack` | `slotLine.returnLocked` puts the slot of a caller that left in the next call, after the answer |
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
| `StreamQuotaBrokenEarlyReturn` | give back the slot of a caller that left at once, without waiting for the answer | the return overtakes the reservation, and nobody gives the slot back |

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
