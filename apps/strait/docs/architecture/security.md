# Security

How the server decides who a caller is, and how it protects secrets: what is encrypted, with
which keys, and which hashes and signatures it computes. Words come from the
[glossary](../../../../GLOSSARY.md).

## Callers

`internal/access` turns a credential into an actor and checks every permission against it.

| Credential | Actor | Grant | Project |
|---|---|---|---|
| API key | the key | its scopes | the key row |
| Session token | a person | their project role and resource policies | `X-Project-Id`, or the token's `project_id`; checked against their organization |
| OIDC token of a user with a role | a person | their project role, capped by the token's scopes | `X-Project-Id`, checked against their role |
| OIDC token matching a claim mapping | a machine, `oidc:<subject>` | the mapping's role and scopes, capped by the token's scopes; never `*`, `api-keys:manage`, `rbac:manage`, or `audit:read` | `X-Project-Id`, checked against `oidc_claim_mappings`; refused when the subject is or was a member of the project's organization |
| Run token | one run | the run | the run |
| Support key | support staff, `support:<grant id>` | the debug bundles, and no permission | the `support_grants` row |
| Management secret | the operator, or a person it names in `X-Actor-Id` | everything | `X-Project-Id` |

A credential with no scopes grants nothing, and a check that cannot be made refuses the
request.

For an API key scoped to one environment, `access.StartTargets` refuses a target outside the
environment on job triggers, `POST /v2/events`, event source subscriptions, pipeline
trigger and retry, run progression (approve, skip, force-complete, resume, pause, cancel,
undo), and pipeline and canary changes (before the change and after it). Dispatch wakes only
the waits registered there, and its `results` leave out everything outside the environment,
including what an earlier delivery of the same event did. A pipeline counts as in the
environment when it runs at least one job and every job it can run is in it; one that runs no
job needs a project-wide key.

The limit is on what the caller asks for, not on what saved work does later. One result of
that is accepted:

- An environment key with `projects:read` reads the usage meters of its whole project.

An `event_emit_key` step wakes a matching wait only in its own environment. Every wait records
its environment when it is created, from jobs as `access.StartTargets` does it: a wait for an
event or an awaited child records the environment of its run (`GetRunEnvironmentID`, since a run
token carries none), and an approval, event or sleep step of a pipeline records the environment
of the jobs the pipeline can run (`PipelineEngine.waitEnvironment`,
`Queries.ListPipelineEnvironmentIDs`). The emitter is read the same way from its pipeline. A
pipeline whose jobs span environments, that runs no job, or whose job is in no environment sits
in none: a wait recorded in none is woken only by a step in none, and a step in none wakes no
wait in an environment. The event is stored with the environment of its
emitter (`StepCallback.emitEvent`), and its delivery compares the two.

A key of one environment creates, reads and moves only the deployments of its environment, and only under the label of that
environment. A deployment whose manifest is a bundle writes the whole project when it is promoted or rolled back, so it
needs a project-wide key from the create on, and the promote asks for the permissions of the apply route. The manifest is
stored as it was sent and `pipelines:read` shows it, so a bundle with a secret value in it is refused at the create. No run
reads a deployment when it starts.

A request that names a project (get, delete, suspension, settings, usage meters, project
budgets) passes `access.ProjectPaths`, which returns the store scope or refuses. The
permission is checked apart, in the project the caller acts in. Organization anomaly
thresholds, like organization budgets, need a caller bound to no environment.

A revoked or expired API key is kept 90 days, then deleted. Creating, rotating, and revoking a
key, and every change to a role or a membership, writes an event into the outbox in the same
transaction. A key event names the key and its prefix, never its hash.

Every write made with the management secret is audited. When the handler records no event of
its own, or the request ends in a server error, `auth.internal_secret_write` records the
method, route, path, and status; a write refused with a 4xx changed nothing and is not
recorded. Reads are not audited: each one under `/v2/` is written to the log.

## Support grants

Support staff read a debug bundle with the key of a support grant. The management secret opens no bundle: it
gets the answer of a run that does not exist.

- Only a person whose role in the project grants `*` makes one, with their own session or OIDC token
  (`access.CanGrantSupport`). An API key is refused, and so is the management secret, because the staff it
  lets in hold it and can name any person in `X-Actor-Id`. Both may list and revoke.
- It is good for at most 72 hours, for one project or one environment of it, and a project has at most 20 open
  ones. The table holds the 72 hours too.
- The key starts with `strait_support_` and is in `support_grants`, not in `api_keys`, with a hash of its own
  kind. So every other route, and the worker gateway, refuses it as an unknown API key.
- Only `GET /v2/runs/{run_id}/debug-bundle` takes it (`supportKeyFirst`). Whatever the reason it does not open a
  run, the answer is that of a run that does not exist.
- The grant is never cached. `GetOpenSupportGrantByHash` checks it on the clock of the database before the read,
  and `RecordSupportRead` again after it, in the transaction that writes `support_grant.bundle_read`. Nothing is
  sent before that commits, so a revoke counts at once and a read that cannot be recorded does not happen.
- Support gets hashes of payloads, outputs, keys, tag values and URL paths, unless the admin allowed values when
  making the grant. Secrets are hidden in both cases.

## Sessions

The dashboard owns sign-in. For its signed-in users it issues session tokens, JWTs that
live at most 5 minutes, and the server verifies them without calling the dashboard on each
request.

1. A bearer token whose audience is `SESSION_AUDIENCE` goes to the session verifier and to
   no other. The audience differs from `OIDC_AUDIENCE`, so an OAuth access token signed with
   the same key never passes as a session.
2. The signature is checked with RS256, ES256, or EdDSA against the key set at `SESSION_JWKS_URL`,
   or against the one key in `SESSION_PUBLIC_KEY_PEM`: exactly one of them is set. A key set URL is
   https or loopback; the key in place needs no request, for servers on one private network. The token must carry the issuer, the audience, a subject, a session id, an issue
   time, an expiry no more than 5 minutes after it, and `token_use=session`.
3. The session id is looked up in `revoked_sessions`. The dashboard pushes ended sessions
   with `POST /v2/instance/sessions/revoke`, which only the management secret may call. A row is
   kept 10 minutes, longer than any token issued before the session ended.
4. The project is `X-Project-Id`, or the token's `project_id` when the request names none.
   The user must belong to its organization either way, so removing a member ends their access
   on the next request.
5. A member with no project role may only call the routes that act on the organization itself:
   `GET /v2/me`, which tells anyone only about themselves,
   `POST /v2/members/self-grant`, which admits organization owners, and
   `GET /v2/api-keys?organization_id=` and the organization cost budget routes under
   `/v2/organizations/{organization_id}/`, which admit owners and admins of that organization. For a
   person, the organization role decides those budget routes and project roles do not count.
   They also reach `POST /v2/cost-holds/{run_id}/approve`, where an owner or admin passes only
   the organization's budgets unless a project role gives them `usage:write`. The usage and
   anomaly settings of an organization admit its owners and admins in the same way.
6. `POST /v2/projects` admits an owner or admin of the organization as a person, never a key,
   and the internal secret, which must name a member as the actor. It runs with no project,
   and makes the creator an admin of the new project in the same transaction.
   `DELETE /v2/projects/{project_id}` needs `projects:manage` in the project, or the owner of its
   organization, who then needs no role in it.
7. A stream that a person opened is checked again while it is open, like the stream of a key. It ends
   soon after the session ended, the person left the organization, or their role no longer
   allows the read. A check that cannot be answered leaves the stream open until the next one.
8. A valid session is limited by its person, never by its address, because everyone behind a
   dashboard shares one. Only a refused token counts toward the lockout of its address. A forwarded
   address is believed only from a proxy in `TRUSTED_PROXIES`.

Each operation names one permission of `domain.Permissions()`, and `internal/rest/testdata/role_routes.txt` lists which
built-in role, member and manager of the organization each of them lets in. What starts something else, such as an event
trigger, also needs the permission to start its target (`requireTrigger`), because nobody is asked when it fires.

The server sets no session cookie. Cookie flags belong to the dashboard.

## Organization membership

The dashboard owns who belongs to an organization. Strait keeps a copy in `org_members`, which
admits session users, limits who gets a project role, and names who may create organization
keys. A missing row denies access, so a copy that lags fails closed for new members and open
for departed ones until their removal arrives.

A removal is also kept in `org_former_members`, in the same transaction, and a claim mapping
refuses anyone found in either table. The subject of the token is matched against the member's
user id. Removals made before Strait learned of a member are not known.

All three routes require the internal secret. A request that also names a project acts for it: `X-Project-Id` of another
organization gets `404`. The dashboard names none.

- `PUT /v2/instance/organizations/{organization_id}/members/{user_id}` adds a member or changes their role.
- `DELETE /v2/instance/organizations/{organization_id}/members/{user_id}` removes one, with every project role and
  resource policy they hold in the organization.
- `PUT /v2/instance/organizations/{organization_id}/members` replaces the whole list. Use it to backfill an
  existing organization and to repair drift. It needs at least one owner, so an empty or
  truncated read of the dashboard's database does not remove everyone.

The dashboard sends these from `apps/app/src/lib/strait-access.server.ts`, and
`bun scripts/sync-organization-members.ts` there backfills every organization.

A call can arrive late or twice, so each one carries the time at which the dashboard read the members in its own database,
by the clock of that database, taken while it holds its lock on the organization. Strait keeps that time of the last
change, the last list, each member and each removal, and compares these times only with each other:

- A list is refused when anything that was read later was applied, or when it has a person who was removed at that time
  or later.
- A change or a removal of one person is refused when a later list or a later change of that person was applied. A person
  who was removed at that time or later is not added. Changes of two people may arrive in either order.
- A refused call answers `409` and changes nothing. The dashboard reads the members again and sends the full list. The
  same call again succeeds and changes nothing.
- A time that is missing, or more than 5 minutes ahead of Strait's clock, is refused. A wrong clock can therefore hold
  back later changes for 5 minutes at most. When the dashboard's clock is set back, its calls are refused until it has
  passed the last time it sent.

Changes of one organization's members take turns. A project role is given in the same turn, so it is either refused
because the person was removed or ended by the removal.

## Signing keys of issuers

Fetched key sets are cached for 5 minutes, so a key the issuer removes stops working within
that time. A token naming an unknown key triggers one fetch, at most once every 10 seconds.
While an issuer cannot be reached, its last keys keep working for up to an hour; after that,
requests are refused. A key set URL is `https`, or `http` to a loopback address: whoever can
rewrite the answer can sign anyone in.

## Outbound destinations

Every call to a URL a project chose goes through `internal/httputil`, which checks the
destination when the URL is saved and again on every connection. Private, loopback, and
link-local addresses are refused unless the operator opens them with
`ALLOW_PRIVATE_ENDPOINTS`, or for log drains with `LOG_DRAIN_ALLOWED_PRIVATE_HOSTS`. Cloud
metadata and link-local addresses and the metadata host names are refused in every mode,
because they hand out the credentials of the machine the server runs on. The SDKs Strait
itself uses, such as the AWS SDK for KMS, read those addresses directly and are not affected.

## Secrets at rest

Job secrets, environment variables, and connection tokens are sealed: each is an envelope
(below) in `secrets.value_sealed` or `connections.tokens_sealed`.

Other stored secrets (notification and log drain credentials, signing secrets) are encrypted
with AES-256-GCM directly under the application key, `SECRET_ENCRYPTION_KEY`, which falls
back to `ENCRYPTION_KEY`. `internal/store` and `internal/rest` do this themselves. The server
does not start without an application key.

No default read returns a sealed value. Lists and lookups select names and metadata, the API
answers an environment variable as `[redacted]`, and a value in memory is a
`domain.SecretValue` or `domain.SealedValue`, which print `[sealed]`. Values are opened only
to dispatch a run, which opens the job's secrets and the environment's `ENDPOINT_URL`, and to
read a debug bundle. A run whose value cannot be opened is not sent without it.

A debug bundle can repeat a secret that the customer's code logged or returned. The read of a
bundle opens every sealed value of the project, so that `internal/debug` can replace each one
by a keyed hash wherever it appears, and refuses the bundle when one cannot be opened. No
request parameter turns this off.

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

`Sealer.OpenAll` opens several values of one scope. Each still has its own data key: the local
provider unwraps them in one operation, and KMS gets one decrypt per value, a few at a time.

### Key providers

| Provider | Wrapping key | Key version | Rotation |
|---|---|---|---|
| `local` | Derived from the application key, one per project and environment | A 64-bit identifier derived from the application key | Put the new key in `SECRET_ENCRYPTION_KEY` and the old one in `ENCRYPTION_KEY_OLD` |
| `aws-kms` | The key in `environments.kms_key_arn`, else `KMS_KEY_ID` | The id of the KMS key material | KMS key rotation; old material stays usable |

The KMS provider sends the project and environment ids as the encryption context, so KMS
logs which scope each decrypt was for. `KMS_REQUIRED=true` refuses the local provider, and a
bucket without `BLOB_S3_KMS_KEY_ID`: the server does not start. The local key must be at least 32 bytes of random data, because it is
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
| API keys, support keys and CLI device codes, looked up by hash | `crypto.HashToken(kind, value)` | SHA-256 under a fixed label per kind, so a value of one kind never matches another |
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

A workflow call on a worker stream is signed when the worker says that it checks signatures
(`reads_signed_calls`) and the scope of its API key has a secret (`worker_signing_secrets`). The gateway signs the
encoded call as one field, so a worker reads nothing that is not signed. This protects a worker from something between it
and the gateway that can change the stream. It does not protect from a gateway that was taken over, and saved steps,
cancels, journal pages and large values are not signed. The rules and the vectors are in
`apps/strait/protocol/worker/v1`.

## Run tokens

A run token is an HS256 JWT signed with `JWT_SIGNING_KEY`, minted and parsed by
`crypto.SignRunToken` and `crypto.ParseRunToken`. It names one run, one attempt, one claim
generation, and for a worker task one assignment. It has no table: the API accepts it while the
run is unfinished and still on that claim, answers `410` for a finished run and `409` for a run
that has moved past the claim, and rejects a token with no expiry, claim or attempt. It
expires 60 seconds after the run timeout. For a run without one it expires the job timeout plus
60 seconds after its minting, or the attempt's timeout plus 60 seconds when a pipeline step or
`ADAPTIVE_TIMEOUT_ENABLED` makes that longer (`domain.RunTokenExpiry`). Every `/v2/sdk` route sits behind the same
middleware, which also puts the claim on the request context, so each store write checks it
again in its own statement or transaction. A spawn with `await_completion` writes the parent's
move to `waiting`, the child and the event the parent waits on in one transaction. Only a stream
chunk, which is published and not stored, is checked before it goes out and not with it. See
[run-lifecycle.md](run-lifecycle.md#the-claim).

An API key or person that can read a run downloads its payload and result through the server too, with
`Content-Disposition: attachment`, `application/octet-stream` and `nosniff`, because the bytes are a customer's.

A run token also uploads and reads the large values of its run (`/v2/sdk/runs/{run_id}/values`). A run reads what it
uploaded, its payload and its result; any other key is not found, also one of the same project. The bytes pass through
the server, so there is no link to the bucket that could outlive the token, and the key of a reference is never used as
an address. A reference customer code sends counts only with the size and hash that were stored.

## Worker connection tokens

A worker opens its stream with an API key, and the key decides at every moment whether the stream
may live. The gateway adds a connection token, an HS256 JWT signed with `JWT_SIGNING_KEY` and
minted and parsed by `crypto.SignConnectionToken` and `crypto.ParseConnectionToken`. It has its
own issuer and audience, so it passes for no other token of Strait and no other token passes for
it. It names the project, the environment, the worker id and the API key id of one stream.

- It lives 5 minutes counted from before the key was read, and never past the end of the key.
- A refresh compares the token with its own stream and then reads the key from the database,
  past the auth cache. The project, the environment, the scope and the lifetime must still hold.
- A stream whose token ends is closed. That bounds how long a stream outlives a revocation whose
  Redis message was lost, also when the node saw no gap: one token life, and up to
  `API_KEY_CACHE_TTL` more when the connect itself read a cached key.
- It opens nothing. A connect takes the API key only, so a stolen token gives no access without a
  stream that is already authenticated as the same worker with the same key. It does show the ids
  it names.

`specs/streamauth` checks these rules against refreshes, revocations, rotations and expiries that
cross each other. A key that cannot connect a worker gets one answer whatever the reason, and the
log holds the reason. No log, audit event or worker row holds a token.

## Secrets in output

Key material and signing secrets travel as `crypto.Secret`, which prints `[redacted]` through
`fmt`, JSON, and `slog`. KMS errors keep the service's error code and drop its message, which
can quote the request. Sealing spans carry only the provider name.
