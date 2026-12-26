# projects

The projects module owns what belongs to an organization's projects and their environments:
creating, suspending, and deleting projects, their settings, environments, secrets,
connections, and members, and the sealing of every secret value. The API calls its
`Service`; `cmd/strait` builds the key provider and gives the store the sealer.

## Interface

`NewService(store)`, `NewConnections(store)`, and `NewPurger(store)` take the part of
`store.Queries` they use. `Purger.WithRecordStore(store)` takes a second one, on the
`strait_purge` role's connection.

- Projects: `CreateProject`, `Project`, `ListProjects`, `DeleteProject`, `SetSuspended`,
  `RequireWritable`, `Settings`, `UpdateSettings`.
- Environments: `CreateEnvironment`, `Environment`, `ListEnvironments`, `UpdateEnvironment`,
  `DeleteEnvironment`, `ArchiveEnvironment`, `UnarchiveEnvironment`, `VariableNames`,
  `OpenVariables`.
- Secrets: `CreateSecret`, `Secret`, `ListSecrets`, `UpdateSecret`, `DeleteSecret`,
  `OpenJobSecrets`.
- Members: `AddMember`, `RemoveMember`, `SyncMembers`, each with the time at which the caller read the members, and
  `AssignRole`.
- Development seed: `SeedDevelopment(ctx, SeedStore, now)` creates an organization, a project with its standard
  environments and roles, and an API key with every project permission (`*`, a year long), in one transaction that
  first checks `store.InstanceIsEmpty`; a database that is not empty is `ErrInstanceNotEmpty` and gets nothing. Its
  context must carry a platform scope. The organization's reference is a public `org_` id of its own, since no
  sign-in service named it. `strait seed-dev` calls it after it checked `STRAIT_ENV`.
- Connections: `Connect`, `Get`, `List`, `Tokens`, `Refresh`, `Expire`, `Revoke`,
  `PurgeRevoked` (rows revoked longer than `RevokedConnectionTTL`).
- Purge: `Due(ctx, now)` lists projects deleted longer than `domain.ProjectReviveWindow`,
  `PurgeBatch(ctx, projectID, now)` deletes part of one and reports when it is done.
  `DueRecords` and `PurgeRecordBatch` do the same for the Records of purged projects;
  `PurgesRecords` is false, and `PurgeRecordBatch` fails, without a record store.
- Errors, matched with `errors.Is`; each also matches the store error behind it:
  `ErrProjectNotFound`, `ErrProjectSuspended`, `ErrActiveRuns`, `ErrEnvironmentNotFound`,
  `ErrSlugTaken`, `ErrLimitReached`, `ErrStandardEnvironmentProtected`, `ErrEnvironmentInUse`,
  `ErrParentCycle`, `ErrParentDepthExceeded`, `ErrSecretNotFound`, `ErrSecretExists`,
  `ErrNotOrgMember`, `ErrMembersOutdated`, `ErrMembersReadAt`, `ErrConnectionNotFound`,
  `ErrConnectionExists`, `ErrConnectionRevoked`, `ErrInvalidSettings`, `ErrSealUnavailable`, `ErrOpenUnavailable`.

What a caller must know:

- Every call takes a store scope. Checking that the caller may use that scope is the caller's
  job.
- Only `RequireWritable` refuses a suspended project. A caller that starts work or changes
  data calls it first. Writes into a deleted project are refused by the store as well.
  `CheckWritable(state)` is the same rule for a state the caller already holds, which the API's
  cached gate uses. A caller that may not act on a state up to 2 seconds old calls
  `RequireWritable`.
- Only `OpenVariables`, `OpenJobSecrets`, and `Connections.Tokens` return values. On any
  error from them, do not go on without the value.

Sealing:

- `NewKeyProvider(ctx, KeyProviderConfig) (crypto.KeyProvider, error)` builds the configured
  adapter. `ErrKMSRequired` when `RequireKMS` is set and the kind is `local`;
  `ErrUnknownKeyProvider` for any other kind than `local` and `aws-kms`.
- `NewSealer(keys, opts...)` with `WithKeyCallTimeout`, `WithKeyRetry`, `WithSealLogger`.
- `Sealer.Seal(ctx, Scope, plain) (Sealed, error)` and
  `Sealer.Open(ctx, Scope, Sealed) ([]byte, error)`.
- `Sealer.OpenAll(ctx, Scope, []Sealed) ([][]byte, error)` opens values of one scope in order.
  It returns all of them or none, and a `*crypto.BatchError` names the value at fault.
- `NewStoreSealer(sealer)` adapts the three to `store.ValueSealer`.
- `Sealed.MarshalBinary` and `ParseSealed`: the bytes a `_sealed` column holds. Store them
  whole; `Sealed.KeyVersion` may be copied to its own column.
- Sealing errors also include `ErrSealedInvalid`, `ErrSealedByOtherProvider`, and
  `ErrKeyVersionUnavailable`, and match the `crypto.ErrKey*` sentinel that caused them.

`Scope` needs a project id. An empty environment id means the value belongs to the whole
project and opens only with an empty environment id, so pass the same scope to `Open` that
you passed to `Seal`. `Scope.KeyID` picks the wrapping key of one environment when sealing.

## Hides

Data keys, ciphers, nonces, the envelope encoding, key store timeouts and retries, and the
store errors behind each typed error.

## Seams

- **Key store** (`crypto.KeyProvider`): the local key and AWS KMS. Real. Only the local key
  also offers `crypto.BatchKeyProvider`.
- **Database** (`Store`, `ConnectionStore`, `PurgeStore`, `RecordPurgeStore`): `store.Queries`,
  and fakes in unit tests. Hypothetical.

## Edges

Imports `internal/crypto`, `internal/domain`, `internal/publicid`, `internal/store`. Imported by `internal/rest` and
`cmd/strait`. `internal/store` does not import it: it declares `ValueSealer`, which
`StoreSealer` satisfies.

## Data

Owns `organizations`, `org_members`, `org_former_members`, `projects`, `project_settings`, `environments`,
`secrets`, and `connections`. The SQL lives in `internal/store`. Deleting a project reads
`runs`, job and pipeline runs alike, and disables the project's jobs and pipelines; archiving an
environment pauses its jobs. The purge deletes every table of a project and then, with a purge
role connection, its Record
([retention and purge](../../docs/architecture/data-and-tenancy.md#retention-and-purge)).

## How it works

1. Creating a project writes the organization if it is new, the project, its three standard
   environments, and its system roles in one transaction.
2. A trigger on each owned table writes the domain event into the outbox in the same
   transaction, so a change that rolls back publishes nothing. Payloads carry ids, names, and
   states, never a value.
3. A write of a secret value seals it before the write transaction starts, so no transaction
   waits on a key store.
4. Seal gets a new data key and its wrapped form from the key provider, encrypts the value
   with the data key binding the envelope header and the scope, then zeroes the data key.
5. Open unwraps the data key under the same scope and authenticates before returning bytes.
6. OpenAll unwraps the data keys of all values before it decrypts any: in one operation when
   the key provider offers a batch form, otherwise one call per value, eight at a time, with
   the first failure canceling the rest.

### Costs

| Operation | Key store calls |
|---|---|
| Seal one value | 1 |
| `OpenAll` of n values, local key | 1; the wrapping key is derived once per key version |
| `OpenAll` of n values, AWS KMS | n, in rounds of 8 |

Reducing the KMS calls would need values to share data keys, which the first rule below
forbids.

`strait_seal_open_batch_items` records the size of each batch, by `key_provider` and
`unwrap` (`together`, or `each` for a provider without a batch form).

## Invariants and gotchas

- One data key per value. Never cache or reuse one.
- The envelope encoding is canonical: a changed, truncated, or extended byte string does not
  open. A format change needs a new version byte, and the old one stays readable.
- A value encrypted directly with the application key is not an envelope; `ParseSealed`
  refuses it.
- A value is bound to its project and environment: a row moved elsewhere does not open.
- Deleting a project is a soft delete. Creating one with the same slug in the organization
  within `domain.ProjectReviveWindow` brings back the same id, environments, settings, and secrets,
  and no member, custom role, policy, API key, or claim mapping: the delete removed those. After
  the window the scheduler purges it, and once the purge has started it is not revived. A trigger
  notes each soft delete and purge in `project_tombstones`, which lets the Record go afterwards.
- A `project.Slug` given by the caller is refused when taken; a slug derived from the name
  takes a number instead.
- `org_members` is a copy of what the sign-in service holds. `SyncMembers` trusts its list
  completely, so the caller must pass every member of the organization.
- A change of the members that was read before one that was applied is `ErrMembersOutdated` and writes nothing. The times
  are those of the sign-in service and are compared only with each other
  ([organization membership](../../docs/architecture/security.md#organization-membership)).
- The members of an organization change under an advisory lock on it, which `AssignRole` shares after it took the lock of
  the project's admins. A change of the members never takes the second one.
- Organizations have no events of their own: an event belongs to a project, so removing a
  member publishes one event for each role it ends.
- `ErrKeyVersionUnavailable` increments `strait_seal_key_version_unavailable_total`, which the
  `StraitSealKeyVersionUnavailable` alert watches.

## Testing

`crypto/keyprovidertest` holds the adapter contract and `crypto/kmsfake` an in-process KMS
that the real SDK client talks to. Unit tests and `FuzzOpenSealed` run without services;
`-tags integration` runs the `Service` and `Connections` against Postgres. Set
`STRAIT_TEST_KMS_ENDPOINT` to also run against a KMS endpoint such as LocalStack. Scenario
prefix: PROJ.

## Changing it

A change to the envelope, the errors, or the options also changes this README and
[security](../../docs/architecture/security.md). A new typed error joins `errors.go` and its
table in `errors_test.go`. A new key provider joins the contract suite and `NewKeyProvider`.
