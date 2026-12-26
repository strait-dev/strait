# Revoke barrier

## Promise

Once the revoke handler has answered success, no node authenticates the key from the old shared
cache entry. A request that could not clear the entry, or could not tell the worker streams, answers
503 and leaves the key revoked; the node that handled it refuses the old entry from then on. A committed revocation or permission removal is refused by the
shared cache as soon as Redis takes a write, whatever the handler managed: the outbox row the change
committed makes the relay write the barrier until it is in L2.

## What each action stands for

| Action | Code |
|---|---|
| `Request` | `handleRevokeAPIKey`: `store.RevokeAPIKey`, then `apiKeyCache.InvalidateWithVersion`; a retry finds the key revoked and goes straight to the invalidation |
| `BarrierWritten` | `Tier.applyBarrier`: the compare-and-set of the barrier entry succeeds |
| `BarrierFailed` | `Tier.applyBarrier`: the compare-and-set fails, and is retried once |
| `DeleteWorked` | `Tier.applyBarrier`: `L2.Delete` after two failed barrier writes |
| `DeleteFailed` | `Tier.applyBarrier`: the delete fails; `floorSet.raise` and the error that the handler turns into 503 |
| `BroadcastFailed` | `handleRevokeAPIKey`: the publish to the worker streams fails after the entry is cleared, and the handler answers 503 |
| `KeepOrUndo` | `rollsBackRequestTx`: a 503 rolls the request back, unless the handler called `commitRequestTxOnServerError` |
| `RelayWrites` | `Relay.writeBarrier` (`cache.BarrierWriter.WriteBarrier`), then `MarkOutboxEvents` in the same pass |
| `RelayFails` | the barrier write fails: `failure` keeps the row pending with a short backoff and never gives up. Without `AckedWrite` the row is marked delivered, as the best-effort bus message did |
| `RedisFails`, `RedisRecovers` | Redis refusing writes, and answering again |
| `ServeFromEntry` | `Tier.loadVersionedThroughL2`: a hit on the old entry, unless `floorSet.get` raised the minimum version above it |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/revoke-barrier
everystate RevokeBarrier.tla                                                  # exit 0
everystate -config RevokeBarrierBroken.cfg RevokeBarrier.tla                  # exit 12, NoServeAfterSuccess
everystate -config RevokeBarrierBrokenNoFloor.cfg RevokeBarrier.tla           # exit 12, RevokerRefusesAfterFailure
everystate -config RevokeBarrierBrokenRollback.cfg RevokeBarrier.tla          # exit 12, FailedRevokeStands
everystate -config RevokeBarrierBrokenBestEffort.cfg RevokeBarrier.tla        # exit 12, DeliveredImpliesBarrier
everystate -config RevokeBarrierBrokenNoRelay.cfg RevokeBarrier.tla           # exit 13, ClosedByRelay
```

The broken configurations remove one guard each:

- `RevokeBarrierBroken.cfg` logs a failed barrier write and answers success, as the code did. A node
  then serves the revoked key from the old entry after success.
- `RevokeBarrierBrokenRollback.cfg` rolls the request back when it answers 503, as the code did. The
  key then stays valid although the operator revoked it.
- `RevokeBarrierBrokenBestEffort.cfg` marks the outbox row delivered when the barrier write failed.
  The old entry is then never cleared, and nothing retries.
- `RevokeBarrierBrokenNoRelay.cfg` has no outbox row. A handler that failed leaves the old entry
  valid for good (until its TTL, which the model does not count), so `ClosedByRelay` fails.
- `RevokeBarrierBrokenNoFloor.cfg` drops the process-local floor. The handler answers 503, but its
  own node still serves the old entry.

## Bounds and limits

Two nodes, two requests, one key, Redis failing twice. TTL expiry is not modelled: it ends the old
entry in every configuration, so the stale window is bounded by the cache TTL (60 s for API keys,
5 min for permissions) even without the relay. Other nodes keep no floor, so while Redis refuses
writes they can serve the old entry; the relay shortens that to the time Redis needs to recover
plus one backoff (at most 15 s). The model checks the relay's barrier, not that its version lines
up with the entry versions the tiers write; `FAILOPEN-BARRIER-8` to `-11` check that in code.
