# Stream auth

## Promise

An open worker stream lives on an API key that can be revoked, rotated or expire at any time. Redis
tells the gateway, and a message can be lost without a trace. The connection token bounds that: the
stream ends with its token, and only a read of the key in the database gives it a new one.

1. A stream does not outlive the revocation of its key by more than one token life, also when the
   message is lost (`RevocationEndsStream`). With the message it ends at once, whatever a refresh is
   doing.
2. No refresh gives a revoked key more time than a token issued at the moment of the revocation
   (`NoTokenAfterRevocation`), also when the key was read just before it and answered after.
3. A stream ends at its key's own expiry, and a rotation never extends it (`ExpiryEndsStream`).
4. A stream that was not told about a rotation ends within one token life of it once the grace period
   is over (`GraceEndsStream`).

The token life is 5 minutes (`connectionTokenTTL`), and it is the recheck period: an SDK refreshes at
two thirds of it, and a worker that never does is closed at the end of it.

## What each action stands for

| Action | Code, `internal/workers` unless said |
|---|---|
| `Init` | `StreamTasks`: the key is checked after both subscriptions, then `newStreamToken` |
| `Revoke`, `Rotate` | `handleRevokeAPIKey` and `handleRotateAPIKey` in `internal/rest`: the commit, then the publish |
| `DeliverNotice` | `listenForAPIKeyRevocation` |
| `DeliverSignal` | `listenForAPIKeyExpiry`: an expiry message |
| `LoseNotice`, `LoseSignal` | a publish that reached no subscriber, with no gap the subscription could report |
| `AskRefresh` | a `token_refresh` message, through `requestRefresh` |
| `ReadKey`, `ReadFails` | `checkAPIKey`, which reads the database and not the auth cache |
| `Answer` | `refreshToken` |
| `KeyTimer`, `TokenTimer` | the two timers of `listenForAPIKeyExpiry` |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/streamauth
everystate StreamAuth.tla                                             # exit 0
everystate -config StreamAuthLongGrace.cfg StreamAuth.tla             # exit 0
everystate -config StreamAuthBroken.cfg StreamAuth.tla                # exit 12, NoTokenAfterRevocation
everystate -config StreamAuthBrokenLifeFromAnswer.cfg StreamAuth.tla  # exit 12, NoTokenAfterRevocation
everystate -config StreamAuthBrokenNoTokenEnd.cfg StreamAuth.tla      # exit 12, RevocationEndsStream
everystate -config StreamAuthBrokenSignalExtends.cfg StreamAuth.tla   # exit 12, ExpiryEndsStream
```

`StreamAuthLongGrace.cfg` is the same code with a grace period longer than what is left of the key.
The broken configurations remove one guard each:

- `StreamAuthBroken.cfg` refreshes the token without reading the key.
- `StreamAuthBrokenLifeFromAnswer.cfg` counts the new life from the answer and not from the moment
  before the key was read.
- `StreamAuthBrokenNoTokenEnd.cfg` leaves a stream open after its token ended, as before connection
  tokens. A lost revocation message then keeps the stream for good.
- `StreamAuthBrokenSignalExtends.cfg` sets the timer to what the expiry message says. The grace period
  of a rotation can end after the key's own expiry, and the stream then lives until the grace ends.

## Bounds and limits

One stream, one revocation, one rotation, a token life of 3 ticks, a grace of 2 or 5, a key that
expires after 6, and 9 ticks.

- The key a stream connects with comes from the auth cache, whose own promise is
  [revoke-barrier](../revoke-barrier/README.md). An entry that is stale because Redis refused the barrier
  adds its remaining life, at most `API_KEY_CACHE_TTL`, before the first token.
- The read after a gap in the control channels (`apiKeyRecheck`) only closes a stream earlier.
- That a token belongs to the stream that shows it is a comparison of its claims, with no order of steps.
