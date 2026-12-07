# Connection lease: a worker stream and its slot

`ConnLease.tla` checks when the gateway closes a worker stream over the connection slot it holds in
Redis (the `workers` limit).

## Promises

| Property | Meaning |
|---|---|
| `NeverClosedWhileTheLeaseRuns` | a failed renewal does not close a stream whose lease still runs |
| `NeverOpenPastItsLease` | a stream does not outlive the last lease it saw renewed |
| `KnownNeverOutlivesHeld` | the node never believes in a slot longer than Redis holds it, even when a reply is lost |

## What each action stands for

All are `grpc.workerService.startWorkerConnectionReservationRenewal`.

| Action | Code |
|---|---|
| `Renew` | the ticker calling `ConnectionLimit.RenewConnection` |
| `Lapse` | the timer set for the end of the lease: one last renewal, then `errWorkerConnectionRenewalFailed` |
| `Outage` | Redis, or the network to it, going away and coming back |

## Design points the broken configurations hold in place

| Configuration | Mistake | Result |
|---|---|---|
| `ConnLeaseBroken` | close on any failed renewal, as before | a blip ends a healthy stream |
| `ConnLeaseBrokenNeverClose` | only log failures | a stream outlives its slot |

## Bounds and what is left out

A lease of 3 ticks, renewals every tick, 9 ticks. Left out: the renewal each heartbeat also makes
(it only lengthens what Redis holds), and the time a renewal call takes (the gateway bounds it by
the renewal interval).

## Run

```sh
cd apps/strait && make specs
```
