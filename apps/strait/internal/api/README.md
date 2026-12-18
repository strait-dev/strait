# api

The HTTP API (chi routing, Huma OpenAPI). The gRPC worker plane is [workers](../workers/README.md). It
authenticates a caller, decides which project the request may touch, admits it against the
database and the enqueue bucket, runs a typed handler inside a project-scoped transaction, and
answers. It owns the contract customers and the dashboard see; run creation, queueing,
dispatch and the pipeline engine live in other modules that its handlers call. `cmd/strait`
builds one `Server` per `api` or `all` process, and an `OpsHandler` per `engine` or `gateway`.

## Interface

- `NewServer(ServerDeps)` builds the `Server`, an `http.Handler` through `ServeHTTP`. Routes and middleware
  are assembled in `routes.go`.
- `NewOpsHandler(OpsHandlerDeps)` (`ops.go`): `/livez`, `/readyz` and `/metrics` for a process with no HTTP API.
  `SetReady` opens readiness, `Drain` refuses it for good. `/metrics` asks for the internal secret with the
  same lockout as here; a health probe that presents a wrong `X-Internal-Secret` counts toward that
  lockout, while a probe with no secret stays public and outside the global rate limit.
- `TypedHandler[I, O](s, status, handler)` wraps a handler `func(ctx, *I) (*O, error)`, and
  `RegisterTypedOp` in `huma_registry.go` registers the same function for OpenAPI, so the spec is
  derived from the real input and output types. A route without an entry in the registry is missing from
  `/reference/openapi.json`, so register every typed route.
- Middleware you will meet: `apiKeyOrSecretAuth` (API key, internal secret, session or OIDC
  token), `sseTokenAuth` (short-lived stream token), `requirePermission(scope)` (RBAC on
  `domain.Scope*`), `projectRateLimit`, `usageHeaders`, `idempotencyMiddleware`, `rlsTxMiddleware`
  (the project transaction), `refuseUnwritableProject`.
- `store_scope.go`: `requestProjectScope`, `requestTenantScope`, `requestScopeIn`. Handlers pass these
  to the store; a request never holds a `store.SystemScope`.
- `applyBundle(ctx, scope, bundle, checksum)` (`bundle_apply.go`): makes the project what a bundle says, all or
  nothing, in the caller's transaction or its own. It writes through the same functions as the route of one
  resource, so a new check belongs in those, not in a handler.
- `moveDeploymentWithBundle` (`deployment_versions.go`): a promote or a rollback of a deployment whose manifest is a bundle.
  The move, the writes of the bundle and the entry of the Record are one transaction, and the move takes the lock on the
  project's configuration first.
- Response contracts a client relies on: `Idempotency-Key` replay, `Retry-After` on 429 (including a request the database admission gate sheds),
  the `X-Strait-Usage-Meter`, `X-Strait-Usage-Limit`, `X-Strait-Usage-Remaining` and `X-Strait-Usage-Reset` headers for the
  tightest run limit, and typed errors mapped in `huma_error.go`.

## Hides

How a caller is authenticated and cached, which pool a statement uses, how admission queues, how the
OpenAPI document is generated and cached.

## Seams

- The store: one interface per area in `store_<area>.go` (and the fenced `activeRunMutationStore` in
  `sdk.go`), each asserted against `store.Queries` at compile time, with mocks in unit tests. A handler
  calls its area through an accessor such as `s.jobStore()`, and a loader that only reads takes the one
  read it makes. `APIStore` is their composition, for `ServerDeps`, transactions and the modules that
  take the store whole. A server built without a transaction pool runs over a mock store and skips the
  project transaction.
- `usageReader`, `enqueueAdmitter`, the project and API key caches, `access` and `projects`: narrow
  interfaces wired in `cmd/strait`.
- `ConnectionLimit` (gRPC): the worker connection limit seam, a nil value admits every worker.
- The audit group commit: `auditAppender` stands for `internal/record`, which the gRPC package cannot
  import.

## Edges

Imports `access`, `bundle`, `projects`, `store`, `runs`, `queue`, `pipelines`, `domain`, `crypto`, `usage`,
`record`, `events`, `cache`, `ratelimit`, `telemetry`, `config`, `debug`, `webhook`, `eventfilter`
and others; some of these edges are on the depguard allowlist and only shrink (see
[architecture overview](../../docs/architecture/overview.md#imports-between-packages)). Imported by
`cmd/strait`, `e2e` and the crash and load harnesses.

## Data

Owns no table. It reads and writes every customer-facing table through `internal/store`, always under
a scope. The idempotency keys of requests are `idempotency_keys` rows managed by the middleware.

## How it works

1. **Outer chain** (`routes.go`): CORS, security headers, request id, tracing, audit context, logging,
   metrics, Sentry, panic recovery, API version header, the database backpressure
   gate, then the per-IP rate limit.
2. **Authenticate** (`middleware.go`): `Bearer strait_...` is an API key looked up by hash through
   `apikeycache` (revocation is a barrier, see `specs/revoke-barrier`); other bearers are the
   internal secret, an SDK run token (`sdk*.go`), a dashboard session or an OIDC token. The caller's
   project (and environment, for an environment-bound key) is put on the context. `bindEnvironment`
   also tells the store, so a row the caller creates is pinned to that environment, and a handler
   reads with `requestTenantScope`. `requirePipelineReach` and `requirePipelineRunReach` guard
   every route under a pipeline or a pipeline run.
3. **Gate**: JSON content negotiation, `projectRateLimit`, usage headers, `requireUUIDPath`,
   `requirePermission`, and `refuseUnwritableProject` (a suspended or deleting project answers before
   any work). `requireUUIDPath` is attached by the router `routes()` registers on, so a new route needs
   nothing: every path parameter is a uuid key unless `path_ids.go` lists it as text. A parameter that
   is no UUID is a 400 before the handler runs; every spelling Postgres reads (a hyphen or none after
   each group of four digits, braces, either case) and the urn form are accepted and reach the handler
   in canonical form. Ids in a query or a body are spelled the
   same way when they are bound (`huma_bridge.go`): every field named `ids`, `..._id` or `..._ids` is
   a uuid key unless `path_ids.go` lists it as text.
4. **Admit and open the transaction**: a trigger takes its enqueue token first, outside any
   transaction, and a pipeline trigger tops up the project's rate limit lease first
   (`prepareLeaseBeforeTx`), so the runs of its first steps spend lease tokens and the request does not
   lock the project's bucket row until it commits; a bulk trigger that spends tokens (an item has a key, or
   a limit counts the runs of the job) reserves one for each item (`reserveBulkBeforeTx`) and gives back
   what it did not use once the transaction ended; the database admission gate (`db_admission_gate.go`) bounds requests by the size of the pool they run on
   (API, trigger or analytics, `db_pool_gates.go`) and answers 429 with `Retry-After` past its line (a step save of a workflow
   gives its slot back once admitted, because it waits in the group commit of the Saver, which holds one connection for a
   whole group and bounds its own queue: `isWorkflowStepSave`); then `rlsTxMiddleware` begins a transaction with the
   project set as the row level security scope (`store.BeginRequestTx`, which sends both with the first
   statement of the handler).

   What decides a trigger is read from Redis on every request: the authentication throttle, the key, the
   quota and the job's dependencies in one pipeline (`prefetchAuth`), or, for a signed-in person, the
   permissions, the quota and the dependencies (`prefetchPersonTrigger`). Each cache serves such a read
   only where it would have served its own, so a revoked key, a removed permission or a lowered quota holds
   for the next request.
   The routes of large values (`run_values.go`: upload and read for a run token, and the downloads
   `/v1/runs/{runID}/payload` and `/result`) are registered without that transaction, because the bytes pass
   through the server while the request runs, for up to 5 minutes.
   So is the debug bundle (`debug_bundle.go`): it is read in a snapshot of its own and written to a temporary file,
   which is sent after the snapshot has ended. A support key goes to `handleReadSupportBundle` (`support_grants.go`)
   before authentication, which records the read after the snapshot and before it sends anything.
   With object storage, `storeLargePayloads` (`large_trigger.go`) runs before `rlsTxMiddleware`: after the key, the
   project rate limit, the permission and the rate limit of the route, it reads a trigger over 256 KB, checks what
   the handler would refuse, stores the payload, and hands on the request with a short stand-in that holds its
   hash. So the request waits for the caller and for object storage with no connection and no admission slot, and
   `largeTriggerSlots` bounds how many do that at a time. The run's id is made there, because it owns the value. A
   trigger whose idempotency key already answers with a run, of a job or a workflow (`large_workflow_trigger.go`),
   stores nothing. A request that still creates no run leaves a value without an owner, which the sweep deletes
   after a day.
5. **Handler**: builds a scope from the request, calls the store and the owning module, and returns
   typed output. Writes that start runs go through `internal/runs` and `queue.EnqueueInTx`, so the
   run and its ready event commit together.
6. **Commit and reply**: the middleware commits a response below 400; a failure to commit is a 500,
   never a 2xx. The commit is waited for up to 10 s, past the end of the request. One that was sent and
   got no answer is a 503 saying that the work may be stored, not the 429 of a request turned away. A response of 400 or more rolls the transaction back, so a refused request keeps none
   of its writes (a 5xx from a handler that called `commitRequestTxOnServerError` is the one
   exception). An audit entry about a refused request is written outside that transaction by
   `emitAuditEventAsync`, whose committer holds its events in memory through a database outage
   (`audit_emit.go`). The response buffered under the transaction is released only after the
   commit or rollback. The idempotency key's result is stored in the same transaction. A handler
   returns a failed call as `internalError(message, err)` (`internal_error.go`), and `answerOf`
   (`error_answer.go`) reads it for `writeTypedError`, `respondServerError` and each item of a bulk
   request. When `err` is a statement the database refused (a duplicate, a missing or referenced row,
   a value it cannot store) the answer is the client error `store.RefusalOf` names, so no handler maps
   a constraint by hand. A run that was not admitted (the enqueue rate, a limit of the project, a route
   not set up yet) answers as it does at a job trigger (`admissionAPIError`). A deadlock, a serialization failure or a lock wait that timed out answers 503
   asking for a retry, the usage lock of a limit check included, and a pipeline run refused because
   its project cannot run answers 404. Any other failure is a 500, logged with its cause and request
   id. A 4xx or a 503 a handler chose is never rewritten.

   A bulk request runs each item through `runItem` (`bulk_item.go`): a savepoint of its own, the same
   reading of its error, a log line for every item that failed, and no idempotency replay when the
   server failed an item.
7. **Streams** (`/v1/runs/{id}/stream`, event and activity streams) skip the timeout and the
   buffered transaction and use the project context only, so the handler must filter by project.
8. **Worker plane** (`internal/workers`): a worker authenticates with an API key over gRPC metadata,
   registers its queues, and receives `TaskAssignment`s on the stream. Heartbeats are batched into
   one database statement per interval. Results come back on the same stream and are finalized by the
   `WorkerRunResultFinalizer`, which owns the run transition for results that arrive outside the wait.

## Invariants and gotchas

- Tenant reads and writes take a `store.ProjectScope`. A statement that reaches a tenant table with
  neither a project nor a named platform scope fails closed. Application filters are the first fence
  and row level security is the second ([data and tenancy](../../docs/architecture/data-and-tenancy.md)).
- `databaseScope` decides what the database shows a statement outside the request transaction: the
  caller's project, every project for the internal secret naming none, organization routes at
  organization scope, else nothing. Do not add a route that widens it.
- A rotation clears the old key from the shared cache after it commits (`registerTxCompletionHooks`),
  so the old key keeps working while the rotation runs and when it rolls back. A revocation clears it
  before the answer, because it answers `503` when it cannot (`specs/revoke-barrier`).
- A write holds one connection from its first statement to its commit. Keep slow work (outbound
  calls, large reads) out of the transaction. It must not wait for work of another request either (a
  cache load in flight): that request may be waiting for one of the connections such writers hold.
  The caches keep to this (`cache.LoadOnce`); a wait added beside them has to ask `store.HoldsConnection`.
- A hidden dead letter answers 404 on every route as a missing run does. `ownedRun` checks it, and a handler
  that reads a run another way calls `refuseHiddenRun` or `dropHiddenRuns`. Only an unmask and a purge may call
  `ownedRunOrHidden`. `TestHiddenRunIsNotFound` walks every route, so a new one fails until it answers the same.
- A route that runs an old run again calls `requireRunJobReach` after it has read the run: the job
  runs as it is configured now, and may have moved to an environment the key does not reach.
- Idempotency applies to mutating routes that carry the middleware; bodies over 16 MiB are streamed
  and never memoized. A non-2xx response releases the key, and so does a 2xx whose handler called
  `forgetIdempotentResult` because the server failed part of the work.
- A signed event takes the replay claim of its signature in the transaction that stores it
  (`specs/event-signature`): a request that does not commit leaves no claim, and a delivery that overlaps
  another is told to send again. Do not take or release that claim on another connection.
- A route that reads a row, changes the fields the request names and writes the row back goes through
  `editRow` (`row_edit.go`, `specs/row-edit`): jobs, pipelines, draft publishes, environments and job groups. The
  write refuses an old copy, and the edit runs once more from the locked row, so edits of different fields
  both stand. A notification channel is locked before it is read. Emit audit events after `editRow`, not in it.
- A bulk route keeps what each item locks until the request commits, so it locks in one order, and
  takes a lock that several items need before the first of them:
  - batch job create: the shared lock on the configuration of each project, the jobs, cron schedule and
    `max_jobs` limit locks by project, then the inserts by project and slug (`specs/batch-create`);
  - bulk dead letter replay: every run row by id, then the replays (`specs/bulk-item-locks`);
  - bulk member assign: the member limit lock, then the items (`specs/bulk-item-locks`);
  - bulk pipeline replay: the run limit locks of its pipelines and their sub-pipelines, a pipeline
    before its sub-pipelines and then by id, then the items by pipeline (`specs/bulk-replay`);
  - bulk run cancel: the pipeline runs of the steps the runs execute, a child before its parent, then the
    counters of the parents that await one, then the runs with every unfinished run below them by id, one
    project at a time (`pipelines.StepCallback.CancelJobRuns`, `specs/lockorder`).

  A new bulk route that locks must say its order here. Locks a start takes inside one item (a
  sub-pipeline after a job step has taken the project's locks, or two parents whose sub-pipelines
  run in opposite order) are not ordered across requests: such a deadlock answers 503 asking for a
  retry.
- A handler must not call the executor or the queue's claim path. Dispatch belongs to `internal/worker`.
- Stored outbound callback URLs (`endpoint_url`, `fallback_endpoint_url`, `webhook_url`, `notify_url`,
  and API key `rotation_webhook_url`) are returned as scheme and host only in job, job version, job batch,
  export, organization, group, API key, and event trigger responses and streams; audit details are
  redacted before they reach logs or dead letters. A saved webhook subscription is therefore tested
  by id (`POST /v1/webhooks/subscriptions/{id}/test`), which sends to the stored URL with the stored
  secret.
- A route that calls a customer's address and waits for the answer (`POST /v1/webhooks/test`,
  `POST /v1/webhooks/subscriptions/{id}/test`, `POST /v1/jobs/{id}/endpoint/verify`) runs outside the
  request transaction (`isCustomerTestCallPath`), so a slow receiver holds no database connection. Its
  reads name the project themselves, and its audit entry commits on its own after the call.
- Auth boundaries are non-negotiable: do not weaken the internal secret flow, the SDK JWT run token,
  RBAC, or the SSRF guards of `httputil` for job endpoints.
- A job's secrets go only where a caller with `secrets:write` sent them. Every route that can change where
  the calls of a job go asks `requireSecretsWriteToEdit` (an edit) or `requireSecretsWriteToRunVersion` (a
  trigger, replay or canary of an older version) in `job_endpoints.go`. A secret of any environment counts.
- An environment-bound key cannot hold project-wide administrative scopes (`*`, `api-keys:manage`,
  `rbac:manage`, `projects:manage`), and project-wide RBAC, member, OIDC mapping and policy routes refuse
  one. Creating an environment-bound key also checks that its environment belongs to the key's project.
- An audit event for a project other than the request's database scope is handed to the audit committer
  after the request ends, so it lands in the target project's chain instead of the caller's transaction.
- Successful request logs are sampled by a server counter, not by a client-supplied request id; logged
  paths, queries and user agents are bounded, and successful health probes are not logged.
- Signed audit exports spool to a temporary file before the signature header is sent, so the HMAC still
  arrives as a header without holding the export in memory.
- New routes need: a registry entry, a permission, an OpenAPI error list, a docs page, and a test that
  hits the real middleware chain.
- CORS denies every cross-origin request when `CORS_ALLOWED_ORIGINS` is empty, except when `STRAIT_ENV`
  is `development` or `test` (`corsOriginPolicy`); the CORS middleware would otherwise allow all.
- A browser reads only what the CORS `ExposedHeaders` list in `routes.go` names, so a new response
  header a client needs goes there too.

## Testing

- Unit tests over a mock store for handlers and middleware (REST prefix); `openapi_schema_test.go`,
  `docs_examples_test.go` and the security gate tests (`security_*_test.go`) check the contract.
- Integration tests (`-tags integration`) run the middleware chain against Postgres and Redis.
  `internal/e2e` drives the whole API.
- `internal/crash/scope_test.go` drives every operation as the application role and fails on a
  statement without a scope (DB-025). Worker plane kills are in `grpcworker.go` and the crash
  matrix.
- Specs: `db-admission`, `request-keys`, `event-signature`, `row-edit`, `key-hint`, `project-state`, `revoke-barrier`, `ratelease`,
  `connlease`, `workerliveness`, `auditgroup`, `triggers`, `admission`.

## Changing it

An endpoint change updates its registry entry, the OpenAPI output, `apps/docs/api-reference`, and the
CLI and SDK contract in their repos. A new setting goes through `internal/config`. A change to
authentication or scope building also changes `docs/architecture/security.md` and
`data-and-tenancy.md`.
