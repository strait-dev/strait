# Key hint

## Promise

A request that carries an API key reads the lockout, the key entry and the quota of the project it
expects the key to belong to in one pipeline. The expectation is a guess kept in this process
(`keyProjectHints`). The guess only saves a round trip:

- the key row decides whether the key is served and which project it belongs to, so a request is
  never counted against another project's quota, and nothing of another project's quota reaches it;
- a key that was revoked, on this node or on another, is refused whatever the hint says, because the
  key entry is read in the same pipeline and meets the barrier the revocation wrote.

## What each action stands for

| Action | Code |
|---|---|
| `Read` | `Server.prefetchAuth`: one pipeline with `AuthLimiter.QueueCheck`, `apiKeyCache.QueueGet` and, when a hint names a project, `quotaCache.QueueGet` for it |
| `Resolve` | `KeyAuthenticator.Authenticate` with `authPrefetch.lookup`, then `authPrefetch.settle` (the guess is kept only when `key.ProjectID` equals it) or `authPrefetch.refused` |
| `Revoke` | `apiKeyCache.InvalidateWithVersion` on this node (drops the hint) or on another (the hint stays) |
| `Corrupt` | a hint that names another project: not reachable by the code, which sets a hint only from an authenticated key row, but checked because the guard does not rely on it |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/key-hint
everystate KeyHint.tla                                          # exit 0
everystate -config KeyHintBroken.cfg KeyHint.tla                # exit 12, AppliesOnlyKeyProject
everystate -config KeyHintBrokenAuth.cfg KeyHint.tla            # exit 12, NeverServesRevoked
```

The broken configurations remove one guard each:

- `KeyHintBroken.cfg` keeps the guessed quota without comparing the guess with the key row. A wrong
  hint then counts the request against another project.
- `KeyHintBrokenAuth.cfg` serves the request from the hint without reading the key. A key revoked on
  another node, whose hint this node still holds, is then served.

## Bounds and limits

Two requests, two projects, one key, one revocation. The model leaves out the lockout read (it is
in the same pipeline but nothing here depends on it), the cache TTL, a pipeline that fails (the
reads are then dropped and made again the ordinary way, which is the unhinted path) and the
barrier's own protocol, which `revoke-barrier` checks.
