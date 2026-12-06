# projects

The projects module owns what belongs to a project and its environments. Its code is sealing:
envelope encryption of their secret values. No other package calls it. The store keeps
encrypting its secret columns with the application key (see
[security](../../docs/architecture/security.md)).

## Interface

- `NewKeyProvider(ctx, KeyProviderConfig) (crypto.KeyProvider, error)` builds the configured
  adapter. `ErrKMSRequired` when `RequireKMS` is set and the kind is `local`;
  `ErrUnknownKeyProvider` for any other kind than `local` and `aws-kms`.
- `NewSealer(keys, opts...)` with `WithKeyCallTimeout`, `WithKeyRetry`, `WithSealLogger`.
- `Sealer.Seal(ctx, Scope, plain) (Sealed, error)` and
  `Sealer.Open(ctx, Scope, Sealed) ([]byte, error)`.
- `Sealed.MarshalBinary` and `ParseSealed`: the bytes a `_sealed` column holds. Store them
  whole; `Sealed.KeyVersion` may be copied to its own column.
- Errors: `ErrSealUnavailable`, `ErrOpenUnavailable`, `ErrSealedInvalid`,
  `ErrSealedByOtherProvider`, `ErrKeyVersionUnavailable`. Match with `errors.Is`; they also
  match the `crypto.ErrKey` sentinel that caused them.

`Scope` needs a project id. An empty environment id means the value belongs to the whole
project and opens only with an empty environment id, so pass the same scope to `Open` that
you passed to `Seal`. On any `Open` error, do not go on without the value.

## Hides

Data keys, ciphers, nonces, the envelope encoding, key store timeouts and retries.

## Seams

- **Key store** (`crypto.KeyProvider`): the local key and AWS KMS. Real.

## Edges

Imports `internal/crypto`. Nothing imports this package.

## Data

None. The package writes no table.

## How it works

1. Seal gets a new data key and its wrapped form from the key provider.
2. It encrypts the value with the data key, binding the envelope header and the scope, then
   zeroes the data key.
3. Open unwraps the data key under the same scope and authenticates before returning bytes.

## Invariants and gotchas

- One data key per value. Never cache or reuse one.
- The envelope encoding is canonical: a changed, truncated, or extended byte string does not
  open. A format change needs a new version byte, and the old one stays readable.
- A value encrypted directly with the application key is not an envelope; `ParseSealed`
  refuses it.
- `ErrKeyVersionUnavailable` increments `strait_seal_key_version_unavailable_total`, which the
  `StraitSealKeyVersionUnavailable` alert watches.

## Testing

`crypto/keyprovidertest` holds the adapter contract and `crypto/kmsfake` an in-process KMS
that the real SDK client talks to. Unit tests and `FuzzOpenSealed` run without services;
`-tags integration` stores envelopes in Postgres. Set `STRAIT_TEST_KMS_ENDPOINT` to also run
against a KMS endpoint such as LocalStack. Scenario prefix: PROJ.

## Changing it

A change to the envelope, the errors, or the options also changes this README and
[security](../../docs/architecture/security.md). A new key provider joins the contract suite
and `NewKeyProvider`.
