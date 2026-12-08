# Revoke barrier

## Promise

Once the revoke handler has answered success, no node authenticates the key from the old shared
cache entry. A request that could not clear the entry answers 503, and the node that handled it
refuses the old entry from then on.

## What each action stands for

| Action | Code |
|---|---|
| `Request` | `handleRevokeAPIKey`: `store.RevokeAPIKey`, then `apiKeyCache.InvalidateWithVersion`; a retry finds the key revoked and goes straight to the invalidation |
| `BarrierWritten` | `Tier.applyBarrier`: the compare-and-set of the barrier entry succeeds |
| `BarrierFailed` | `Tier.applyBarrier`: the compare-and-set fails, and is retried once |
| `DeleteWorked` | `Tier.applyBarrier`: `L2.Delete` after two failed barrier writes |
| `DeleteFailed` | `Tier.applyBarrier`: the delete fails; `floorSet.raise` and the error that the handler turns into 503 |
| `ServeFromEntry` | `Tier.loadVersionedThroughL2`: a hit on the old entry, unless `floorSet.get` raised the minimum version above it |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/revoke-barrier
everystate RevokeBarrier.tla                                                  # exit 0
everystate -config RevokeBarrierBroken.cfg RevokeBarrier.tla                  # exit 12, NoServeAfterSuccess
everystate -config RevokeBarrierBrokenNoFloor.cfg RevokeBarrier.tla           # exit 12, RevokerRefusesAfterFailure
```

The broken configurations remove one guard each:

- `RevokeBarrierBroken.cfg` logs a failed barrier write and answers success, as the code did. A node
  then serves the revoked key from the old entry after success.
- `RevokeBarrierBrokenNoFloor.cfg` drops the process-local floor. The handler answers 503, but its
  own node still serves the old entry.

## Bounds and limits

Two nodes, two requests, one key. TTL expiry is not modelled: it ends the old entry in every
configuration, so the stale window is bounded by the cache TTL (60 s for API keys, 5 min for
permissions). Other nodes keep no floor, so while a request is failing they can serve the old
entry; that is why the request is not answered as a success. A permission change has no retry,
so its failure is logged only and the window is the TTL.
