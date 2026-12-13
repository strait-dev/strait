# Connection lease: a worker stream and its slot

`ConnLease.tla` checks when the gateway closes a worker stream over the connection slot it holds in
Redis, when the operator configured the limit (`workers` or `workers_per_key`). Streams that only the built-in
limits count stay open through an outage: see [streamquota](../streamquota/README.md).

## Promises

| Property | Meaning |
|---|---|
| `NeverClosedWhileTheLeaseRuns` | a failed renewal does not close a stream whose lease still runs |
| `NeverOpenPastItsLease` | a stream does not outlive the last lease it saw renewed |
| `KnownNeverOutlivesHeld` | the node never believes in a slot longer than Redis holds it, even when a reply is lost |

## What each action stands for

All are `grpc.workerLiveness`, which renews the reservations of every stream on a node together.

| Action | Code |
|---|---|
| `Renew` | `renewConnections` calling `ConnectionLimit.RenewConnections`, from a third of the lease on |
| `Lapse` | `run` waking when a reservation that failed to renew runs out: one last renewal, then `errWorkerConnectionRenewalFailed` |
| `Outage` | Redis, or the network to it, going away and coming back |

## Design points the broken configurations hold in place

| Configuration | Mistake | Result |
|---|---|---|
| `ConnLeaseBroken` | close on any failed renewal, as before | a blip ends a healthy stream |
| `ConnLeaseBrokenNeverClose` | only log failures | a stream outlives its slot |

## Bounds and what is left out

A lease of 3 ticks, renewals every tick, 9 ticks. Left out: the time a renewal call takes (the
gateway bounds it by a third of the lease, at most 2 s).

## Run

```sh
cd apps/strait && make specs
```
