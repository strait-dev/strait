# apikeycache

The shared rules for caching an API key by its hash. `internal/rest` (the REST path) and
`internal/workers` (the worker plane) both authenticate with the same keys; this package gives
them one cache, one loader shape, one refresh timing and one way to copy a key, so the two planes
cannot disagree about a key's version or leak a secret into shared storage.

## Interface

- `NewTier(client, ttl)`: the cache of keys by hash. With a Redis client entries live there only;
  without one they live in the process.
- `Loader`: `func(ctx, keyHash) (*domain.APIKey, error)`, the store lookup each caller supplies.
- `VersionedLoader(loader, notFound)`: adapts a `Loader` to the `cache` package's versioned loader. A
  not-found error becomes a negative entry (nil value, version 0) rather than an error.
- `RefreshAfter(ttl)`: a third of the TTL, the point where a cached key is refreshed in the background.
- `Version(key)`: the key's `CacheVersion`, or 1 when unset. A cache write with an older version is
  rejected.
- `Clone(key)` and `Sanitize(key)`: a copy whose slices a reader cannot mutate; `Sanitize` also
  drops `RotationWebhookSecret`, which must never reach Redis.

## Hides

The tier's configuration. The Redis key layout belongs to `internal/cache`, and invalidation to
`internal/rest`.

## Seams

None. The store lookup is passed in as a `Loader`.

## Edges

Imports `cache`, `domain` and the Redis client interface. Imported by `internal/rest` and `internal/workers`.

## Data

None. The keys are rows of `api_keys`, read by the caller's loader.

## How it works

1. A caller wraps its store lookup with `VersionedLoader` and hands it to a `cache` instance.
2. A hit older than `RefreshAfter(ttl)` is refreshed in the background; a miss loads and stores with
   `Version(key)`.
3. Revocation writes a barrier that the caller checks before it trusts a cached entry
   ([specs/revoke-barrier](../../specs/revoke-barrier/README.md)).

## Invariants and gotchas

- Never store a key without `Sanitize`: rotation webhook secrets are credentials.
- A stale write must lose: the store returns a new `CacheVersion` with each write of a key row, and
  a cache write that carries an older version is refused.
- The negative entry for a missing key is deliberate: it stops repeated lookups of a bad key from
  reaching Postgres.

## Testing

A small unit test file covers clone isolation, sanitizing and versions. Cache coherence and the revoke
barrier are specified in `specs/revoke-barrier` and `specs/key-hint` and exercised by the API tests.

## Changing it

A new field on `domain.APIKey` that is a secret goes into `Sanitize`; a new mutable slice goes into
`Clone`. Both callers pick the change up without edits.
