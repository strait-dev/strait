# crypto

Shared cryptography: the key provider adapters, request signing and verification, the hashes
of stored secrets, the redacting secret type, and the application-key ciphers. The API, the
worker plane, the store, the scheduler, webhooks, notifications, and `projects` call it.

## Interface

- **Key provider**: `KeyProvider` (`Name`, `NewDataKey`, `UnwrapDataKey`) with `KeyScope`,
  `WrappedKey`, and `DataKey`. `BatchKeyProvider` adds `UnwrapDataKeys`, which unwraps keys
  of one scope together and returns all or none, naming the failed one with `*BatchError`.
  `NewLocalKeyProvider(current, previous...)` and
  `NewKMSKeyProvider(client, defaultKeyID)` with `NewKMSClient`. `KeyScope.KeyID` names the
  KMS key of one environment; empty uses the default key. A call makes one attempt; the
  caller sets deadlines and retries. Errors: `ErrKeyStoreUnavailable`,
  `ErrKeyStoreThrottled`, `ErrKeyStoreTimeout`, `ErrKeyDisabled`, `ErrKeyDeleted`,
  `ErrKeyAccessDenied`, `ErrKeyVersionUnavailable`, `ErrWrappedKeyInvalid`,
  `ErrForeignWrappedKey`, `ErrKeyScope`, `ErrInvalidLocalKey`.
- **Signing**: `SignRequest` and `VerifyRequestSignature` sign and check a request, with the
  run ID when it is about a run. `SignWebhookRequest` and `VerifyWebhookSignature` are the
  webhook forms, which have no run ID. Verifiers take `SigningSecrets` and apply
  `WebhookTimestampTolerance`. Errors: `ErrMissingSecret`, `ErrMissingHeader`,
  `ErrMalformedHeader`, `ErrStale`, `ErrBadSignature`, `ErrNilRequest`,
  `ErrUnsupportedAlgorithm`. Verification does not detect replays.
- **Run tokens**: `SignRunToken(key, RunTokenClaims, expiresAt)` and
  `ParseRunToken(key, token, now)`. The claims name the run, the attempt, the claim
  generation, and for a worker task the assignment. Both dispatch paths mint here and the API
  verifies here. Parsing checks signature, issuer and expiry; the caller checks the claims
  against the run.
- **Connection tokens**: `SignConnectionToken(key, ConnectionTokenClaims, issuedAt, expiresAt)` and
  `ParseConnectionToken(key, token, now)`. The claims name the project, environment, worker and API key
  of one worker stream. The key is that of the run tokens, and the issuer and audience keep the two
  apart. `ErrConnectionToken` covers every refusal.
- **API keys**: `NewAPIKey` makes a raw key, `strait_` and 64 hex characters of 256 random bits, for the API and
  the development seed alike.
- **Hashes**: `HashToken(kind, value)` and `HashAPIKey` for secrets looked up by hash;
  `HashHiddenField` with `NewHiddenFieldKey` (`ErrHiddenFieldKey`) for low-entropy values;
  `SHA256Hex` and `SHA256HexReader` for plain digests.
- **Public keys**: `ParsePublicKeyPEM` reads one RSA (2048 bits or more), P-256 or Ed25519 public key,
  also from one line with `\n` in place of the line ends.
- **Secret**: holds bytes that print as `[redacted]`. `Reveal` copies them out.
- **Secret formats**: `SecretShapes()` lists the known ones, such as a provider key or a Slack webhook, and
  `HoldsSecretShape(text)` looks for them. The Record and the export of a bundle remove what matches.
  A private key matches with its body, to the end of the text when its last line is missing.
- **Application-key ciphers**: `Encryptor`, `KeyRotator`, `EncryptField`, `DecryptField`.
- `ConstantTimeEqual` and `ConstantTimeEqualString`: false when either side is empty.

## Hides

Key derivation, nonce handling, the KMS request shapes, and how SDK errors become the typed
errors.

## Seams

- **Key store** (`KeyProvider`): local key and AWS KMS. Real.
- **Batch unwrap** (`BatchKeyProvider`): the local key only; KMS decrypts one key per call.
  Hypothetical.
- **KMS API** (`KMSAPI`): the AWS client. Tests point the real client at `kmsfake`.

## Edges

Imports only `domain` from this module. `access`, `rest`, `bundle`, `workers`, `config`, `debug`, `dispatch`,
`notification`, `projects`, `queue`, `scheduler`, `store`, `webhook`, `worker`, `workflows`, `workflowclient` and
`cmd/strait` import it.

## Data

None.

## How it works

See [security](../../docs/architecture/security.md).

## Invariants and gotchas

- Token labels (`TokenKind`) and the local provider's derivation strings are part of stored
  data. Changing one makes stored hashes or envelopes unreadable.
- KMS errors keep the error code only. Service messages can quote the request, which holds
  key material.
- A wrapped key is bound to its scope, and a provider unwraps only its own.
- `Secret` keeps its bytes behind two pointers. `fmt` calls no methods on an unexported field,
  and for `%s` and `%q` it follows one pointer, so one level would print the bytes.
- `testdata/signing-vectors.json` at the module root is shared with the SDKs. Change the
  scheme and the file together, and sync the SDK.

## Testing

`keyprovidertest` is the contract every adapter passes; `kmsfake` speaks the KMS protocol in
process. Unit and fuzz tests only. Scenario prefix: CRY, and PROJ for the key provider rows.

## Changing it

An interface change also changes `projects`, this README, and
[security](../../docs/architecture/security.md). A signing change changes the vectors file and
the SDKs.
