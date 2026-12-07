# Security

How the server protects secrets: what is encrypted, with which keys, and which hashes and
signatures it computes. Words come from the [glossary](../glossary.md).

## Secrets at rest

Job secrets, environment variables, and connection tokens are sealed: each is an envelope
(below) in `secrets.value_sealed` or `connections.tokens_sealed`.

Other stored secrets (notification and log drain credentials, signing secrets) are encrypted
with AES-256-GCM directly under the application key, `SECRET_ENCRYPTION_KEY`, which falls
back to `ENCRYPTION_KEY`. `internal/store` and `internal/api` do this themselves. The server
does not start without an application key.

No default read returns a sealed value. Lists and lookups select names and metadata, the API
answers an environment variable as `[redacted]`, and a value in memory is a
`domain.SecretValue` or `domain.SealedValue`, which print `[sealed]`. Values are opened only
to dispatch a run. A run whose value cannot be opened is not sent without it.

## Sealing

`internal/projects` seals a value with envelope encryption.

1. `Sealer.Seal(ctx, scope, plain)` asks the key provider for a new data key. Every value
   gets its own.
2. It encrypts the value with AES-256-GCM and keeps only the wrapped form of the data key.
3. The envelope holds the provider name, the wrapping key id and version, the wrapped data
   key, the nonce, and the ciphertext.

The scope is a project and an environment. It is bound twice: the key provider refuses to
unwrap the data key under another scope, and the ciphertext authenticates the scope and the
whole envelope header. A value sealed for one environment does not open for another.

### Key providers

| Provider | Wrapping key | Key version | Rotation |
|---|---|---|---|
| `local` | Derived from the application key, one per project and environment | A 64-bit identifier derived from the application key | Put the new key in `SECRET_ENCRYPTION_KEY` and the old one in `ENCRYPTION_KEY_OLD` |
| `aws-kms` | The key in `environments.kms_key_arn`, else `KMS_KEY_ID` | The id of the KMS key material | KMS key rotation; old material stays usable |

The KMS provider sends the project and environment ids as the encryption context, so KMS
logs which scope each decrypt was for. `KMS_REQUIRED=true` refuses the local provider: the
server does not start. The local key must be at least 32 bytes of random data, because it is
not stretched.

### Failures

The sealer gives each key store call 3 seconds and tries a throttled or unavailable store 4
times with exponential backoff. It never returns partial data and has no plaintext fallback.

| Error | Meaning |
|---|---|
| `ErrSealUnavailable` | No data key; nothing was sealed |
| `ErrOpenUnavailable` | The data key could not be unwrapped |
| `ErrKeyVersionUnavailable` | The key version is gone; also raises `StraitSealKeyVersionUnavailable` |
| `ErrSealedInvalid` | The envelope is malformed, changed, or belongs to another scope |
| `ErrSealedByOtherProvider` | Another key provider sealed the value |

Each also matches the `crypto.ErrKey` sentinel behind it (unavailable, throttled, timeout,
disabled, deleted, access denied).

### What a database dump reveals

A dump of envelopes holds no usable key. It shows, per envelope: the provider name, the key
id (a KMS ARN or `local`), the key version, an encrypted data key, a nonce, and a ciphertext
whose length follows the value's. Opening one needs permission to use the KMS key, or the
application key; the database has neither. With the local provider, someone who holds a dump
can test guesses of the application key against it, which is why the key must be random.

## Hashes

| Use | Function | Form |
|---|---|---|
| API keys and CLI device codes, looked up by hash | `crypto.HashToken(kind, value)` | SHA-256 under a fixed label per kind, so a value of one kind never matches another |
| Stand-ins for hidden field values | `crypto.HashHiddenField(projectKey, value)` | HMAC-SHA256 under a per-project secret, so a short value cannot be guessed from the hash |

The labels are part of every stored hash. Changing one invalidates the stored secrets of
that kind.

## Request signing

`X-Strait-Signature` is `v1=` and the hex HMAC-SHA256 of the unix-seconds timestamp, the run
ID when the request is about a run, and the exact body bytes, joined by dots. An HTTP job call
and a worker assignment sign the run ID; a webhook delivery and an endpoint test sign
timestamp and body. A verifier accepts a timestamp within 300 seconds of its clock.
`apps/strait/testdata/signing-vectors.json` holds the vectors that the server tests and the
SDK verifiers share.

## Run tokens

A run token is an HS256 JWT signed with `JWT_SIGNING_KEY`, minted and parsed by
`crypto.SignRunToken` and `crypto.ParseRunToken`. It names one run, one attempt, one claim
generation, and for a worker task one assignment. It has no table: the API accepts it while the
run is unfinished and still on that claim, answers `410` for a finished run and `409` for a run
that has moved past the claim, and rejects a token with no expiry, claim or attempt. It
expires 60 seconds after the run timeout. For a run without one it expires the job timeout plus
60 seconds after its minting, or the step timeout plus 60 seconds when the run's workflow step
sets a longer one (`domain.RunTokenExpiry`). Every `/sdk/v1` route sits behind the same
middleware, which also puts the claim on the request context, so each store write checks it
again in its own statement or transaction. A spawn with `await_completion` writes the parent's
move to `waiting`, the child and the event the parent waits on in one transaction. Only a stream
chunk, which is published and not stored, is checked before it goes out and not with it. See
[run-lifecycle.md](run-lifecycle.md#the-claim).

## Secrets in output

Key material and signing secrets travel as `crypto.Secret`, which prints `[redacted]` through
`fmt`, JSON, and `slog`. KMS errors keep the service's error code and drop its message, which
can quote the request. Sealing spans carry only the provider name.
