# Request keys

## Promise

An `Idempotency-Key` replays a response only to a request with the body that produced it, and one
request at a time does the work of a key.

## What each action stands for

| Action | Code |
|---|---|
| `Claim` | `store.TryAcquireIdempotencyKey`: under the key's advisory lock, insert the pending row with the request hash, or compare the hash and read the row; `api.idempotencyMiddleware` answers 422, 409 or the replay |
| `Complete` | `store.CompleteIdempotencyKey` after a 2xx |
| `Release` | `store.DeleteIdempotencyKey` after an error, a panic or an oversized response |
| `Expire` | the row's `expires_at`, and `store.CleanExpiredIdempotencyKeys` |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/request-keys
everystate RequestKeys.tla                                    # exit 0
everystate -config RequestKeysBroken.cfg RequestKeys.tla      # exit 12, ReplayMatchesBody
```

`RequestKeysBroken.cfg` drops the comparison, which is how the key behaved before it stored a hash:
a request with another body is answered with the first one's response.

## Bounds and limits

Three requests, two bodies, one key. The model assumes a row never expires while a request holds
it. A request that ran longer than the 24 hour TTL could find its row replaced and store its
response under another body's hash; the request timeout is far shorter. The trigger key of a job,
which answers a repeated trigger with its run, is a separate row ([triggers](../triggers/README.md)).
