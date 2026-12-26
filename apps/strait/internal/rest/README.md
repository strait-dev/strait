# rest

The HTTP API (chi routing, Huma OpenAPI). The gRPC worker plane is [workers](../workers/README.md). It
authenticates a caller, decides which project the request may touch, admits it against the
database and the enqueue bucket, runs a typed handler inside a project-scoped transaction, and
answers. It owns the contract customers and the dashboard see; run creation, queueing,
dispatch and the pipeline engine live in other modules that its handlers call. `cmd/strait`
builds one `Server` per `api` or `all` process, and an `OpsHandler` per `engine` or `gateway`.

## Interface

- `NewServer(ServerDeps)` builds the `Server`, an `http.Handler` through `ServeHTTP`. The middleware of every
  request is in `routes.go`, the middleware of each plane in `plane.go`.
- `Op` and `Add` (`operation.go`): the operation table. An operation is written once, as an entry in the
  `routes_<area>.go` of its area, with its path, plane, permission, status, idempotency, limit and errors. The router,
  the permission check and the OpenAPI document are made from it. See [Changing it](#changing-it).
- Three planes: `/v2` for a customer, `/v2/sdk` for the code of a run, with its run token, and `/v2/instance` for the
  operator, with the internal secret only. Any other caller gets the 404 of a path with no route there, so the instance
  does not say what it has. `openapi.json` describes the first two and `instance-openapi.json` the third. `/v1` has no
  route.
- `GET /health` answers `status`, `version`, `timestamp`, `api_version` and `min_cli_version`. The last two are
  `APIVersion` and `MinCLIVersion` of `api_version.go`, the one place they are kept: a CLI reads them before it sends
  anything else.
- `NewOpsHandler(OpsHandlerDeps)` (`ops.go`): `/livez`, `/readyz` and `/metrics` for a process with no HTTP API.
  `SetReady` opens readiness, `Drain` refuses it for good. `/metrics` asks for the internal secret with the
  same lockout as here; a health probe that presents a wrong `X-Internal-Secret` counts toward that
  lockout, while a probe with no secret stays public and outside the global rate limit.
- `TypedHandler[I, O](s, status, handler)` wraps the `Handle` of an entry, a `func(ctx, *I) (*O, error)`. The
  document gets its schemas from the same types. An entry with `Serve` writes its own answer, and its types only
  describe it.
- Middleware you will meet: `apiKeyOrSecretAuth` (API key, internal secret, session or OIDC
  token), `sseTokenAuth` (short-lived stream token), `requirePermission(scope)` (RBAC on
  `domain.Permission*`), `projectRateLimit`, `usageHeaders`, `idempotencyMiddleware`, `rlsTxMiddleware`
  (the project transaction), `refuseUnwritableProject`.
- `store_scope.go`: `requestProjectScope`, `requestTenantScope`, `requestScopeIn`. Handlers pass these
  to the store; a request never holds a `store.SystemScope`.
- `applyBundle(ctx, scope, bundle, checksum)` (`bundle_apply.go`): makes the project what a bundle says, all or
  nothing, in the caller's transaction or its own. It writes through the same functions as the route of one
  resource, so a new check belongs in those, not in a handler.
  A schedule in it starts runs that nobody asks for, so a changed one needs `schedules:write` and the trigger permission
  of its target, checked before the first write (`bundle_schedules.go`), and a new one counts to the `cron_schedules` limit.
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
- The audit group commit: `auditAppender` stands for `internal/record`, which the gRPC package cannot
  import.

## Edges

Imports most modules of `internal/`: the ones that own an area (`access`, `approvals`, `bundle`, `insights`, `pipelines`,
`projects`, `runs`, `triggers`, `usage`, `workflows`), `store`, `queue`, `record` and `events` among them, but neither
`worker` nor `workers`. Some of these edges are on the depguard allowlist and only shrink (see
[architecture overview](../../docs/architecture/overview.md#imports-between-packages)). Imported by
`cmd/strait`, `e2e` and the crash and load harnesses.

## Data

Owns no table. It reads and writes every customer-facing table through `internal/store`, always under
a scope. The idempotency keys of requests are `idempotency_keys` rows managed by the middleware.

## How it works

1. **Outer chain** (`routes.go`): CORS, security headers, request id, tracing, audit context, logging,
   metrics, Sentry, panic recovery, API version header, the database backpressure
   gate, then the limit of the client address (`routeLimits.countAddress`). It leaves a request with a
   credential to its sign-in, so a route that nobody signs in to counts it again (`countOpenRoute`). A project whose limits cannot be read gets 503, not the default limit.
2. **Authenticate** (`middleware.go`): `Bearer strait_...` is an API key looked up by hash through
   `apikeycache` (revocation is a barrier, see `specs/revoke-barrier`); other bearers are the
   internal secret, an SDK run token (`sdk*.go`), a dashboard session or an OIDC token. A person
   with no project reaches only what `isProjectlessRoute` names. The caller's
   project (and environment, for an environment-bound key) is put on the context. `bindEnvironment`
   also tells the store, so a row the caller creates is pinned to that environment, and a handler
   reads with `requestTenantScope`. `requirePipelineReach` guards every route
   under a pipeline.
3. **Gate**: JSON content negotiation, `projectRateLimit`, usage headers, `requireUUIDPath`,
   `requirePermission`, and `refuseUnwritableProject` (a suspended or deleting project answers before
   any work). `testdata/operations.txt` lists what runs for each operation, in order: the plane, its sections, the
   ids of the path, then the project, the permission, the idempotency and the limit of the operation.
   `requireUUIDPath` is attached by the router that `routes()` registers on, so a new route needs
   nothing: every path parameter is in `pathIDs` (`ids.go`) with the prefix of its kind, or `path_ids.go` lists it
   as text. An id of another kind is a 404 and text that is no id, a bare UUID included, a 400, before the handler runs. The handler gets the
   UUID. A guard of a section runs before that, and reads the path with `uncheckedPathID`. Ids in a query or a body are
   read the same way when they are bound, and an answer gets its prefixes as it is encoded (`public_ids.go`).
4. **Admit and open the transaction**: a trigger takes its enqueue token first, outside any
   transaction, and a pipeline trigger tops up the project's rate limit lease first
   (`prepareLeaseBeforeTx`), so the runs of its first steps spend lease tokens and the request does not
   lock the project's bucket row until it commits; a bulk trigger that spends tokens (an item has a key, or
   a limit counts the runs of the job) reserves one for each item (`reserveBulkBeforeTx`) and gives back
   what it did not use once the transaction ended; the database admission gate (`db_admission_gate.go`) bounds requests by the size of the pool they run on
   (API, trigger or analytics, `db_pool_gates.go`) and answers 429 with `Retry-After` past its line (a step save of a workflow
   gives its slot back once admitted, because it waits in the group commit of the Saver, which holds one connection for a
   whole group and bounds its own queue: `isWorkflowStepSave`); then `rlsTxMiddleware` begins a transaction with the
   project set as the row level security scope (`store.BeginRequestTxWith`, which sends both with the first
   statement of the handler). It reads the body first (`peekRequestBody`), and the transaction takes its connection
   with that first statement, so a caller that sends its body slowly, or a cache that answers late, holds none.
   The admission slot goes the same way (`dbSlot`, `db_slot.go`): a trigger that the line has no room for is refused
   before it authenticates (`look`, which takes no place in the line), any other write with a body lends its slot back
   while it waits for the body, and the first statement takes one until the connection is given back. A request must not
   stand in the line twice: the gate refuses by the length of the line, which would then look twice as long as it is. A request that then gets no slot or no
   connection is a 429 whatever its handler made of the error (`store.RequestTxRefusal`), and it stored nothing.

   What decides a trigger is read from Redis on every request: the authentication throttle, the key, the
   quota and the job's dependencies in one pipeline (`prefetchAuth`), or, for a signed-in person, the
   permissions, the quota and the dependencies (`prefetchPersonTrigger`). Each cache serves such a read
   only where it would have served its own, so a revoked key, a removed permission or a lowered quota holds
   for the next request.
   The routes of large values (`run_values.go`: upload and read for a run token, and the downloads
   `/v2/runs/{run_id}/payload`, `/result` and `/values/{value_id}`, in `PlaneDownload`) run without that transaction, because the bytes pass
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
   A single trigger with no key and no counted limit marks its enqueue as the last write of the request
   (`queue.WithFinalEnqueue`), and the insert then commits by itself (`store.CommitWith`). Nothing after it in the
   handler may fail: the run is stored, and an error would tell the caller that it is not.
   A key that a run holds is answered with that run, whatever else is wrong with the trigger. The claim of the key
   finds that run, so a single trigger looks the key up first only when it may end without a claim (`claimReadsTriggerKey`),
   and otherwise before it refuses (`replayOr`). A new refusal on this path must go through `replayOr`.
6. **Commit and reply**: the middleware commits a response below 400; a failure to commit is a 500,
   never a 2xx. A request that its last statement committed already is only answered (`store.RequestTxCommitted`). The commit is waited for up to 10 s, past the end of the request. One that was sent and
   got no answer is a 503 saying that the work may be stored, not the 429 of a request turned away. A response of 400 or more rolls the transaction back, so a refused request keeps none
   of its writes (a 5xx from a handler that called `commitRequestTxOnServerError` is the one
   exception). An audit entry about a refused request is written outside that transaction by
   `emitAuditEventAsync`, whose committer holds its events in memory through a database outage
   (`audit_emit.go`). The response buffered under the transaction is released only after the
   commit or rollback. The idempotency key's result is stored in the same transaction. A handler
   returns a failed call as `internalError(message, err)` (`internal_error.go`), and `answerOf`
   (`error_answer.go`) reads it for `writeTypedError`, `respondServerError` and each item of a bulk
   request. An error of a module has one status and one code, in the table of `errors.go`, so a handler that has
   nothing to add returns `internalError` and the caller reads what the table says. When `err` is a statement the database refused (a duplicate, a missing or referenced row,
   a value it cannot store) the answer is the client error `store.RefusalOf` names, so no handler maps
   a constraint by hand. A run that was not admitted (the enqueue rate, a limit of the project, a route
   not set up yet) answers as it does at a job trigger (`admissionAPIError`). A deadlock, a serialization failure or a lock wait that timed out answers 503
   asking for a retry, the usage lock of a limit check included. Any other failure is a 500, logged with its cause and request
   id. A 4xx or a 503 a handler chose is never rewritten.

   A bulk request runs each item through `runItem` (`bulk_item.go`): a savepoint of its own, the same
   reading of its error, a log line for every item that failed, and no idempotency replay when the
   server failed an item.
7. **Streams** (`/v2/runs/{run_id}/stream`, event and activity streams) skip the timeout and the
   buffered transaction and use the project context only, so the handler must filter by project.
   `streamKey` checks the key or the person who opened one again while it is open, and ends it when they lost access.

### Rate limits of a caller

`projectRateLimit` counts a request in the bucket of the first limit it finds (`resolveRateLimit`): the limit of the API
key itself, the limit in the settings of the project, then `DEFAULT_API_KEY_RATE_LIMIT`, which is off by default. The
first and the last count each key alone, and the last counts each signed-in person alone. The limit of a project is one
bucket for all of its callers. A limit of the project in `USAGE_LIMITS` replaces the limit in the settings and the
default, and a key keeps its own bucket beside it only when that one is tighter (`applyConfigRateLimit`). The internal
secret is not counted. A workflow step save has no middleware for this: its handler counts it in the buckets of the project
(`limitWorkflowStep`).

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
  that shows what another row keeps of a run takes it out (`hideStepValues`). Only an unhide and a purge may call
  `ownedRunOrHidden`. `TestHiddenRunIsNotFound` walks every route, so a new one fails until it answers the same.
- Cancel, pause, resume and replay of a run of any kind go through `RunControls` (`runs.Controls`, set with
  `SetRunControls`), which finds the run in the scope of the caller and checks the environment of its job as it is now.
  The handlers map its refusals in `runOperationError`, write the audit entry, and answer with the run as it is then.
  An operation that the kind does not have answers 422 `not_supported_for_kind`.
- A replay needs `runs:write`, the permission to trigger what ran, or for a dead letter `dead-letters:replay`
  (`runToReplay`). A caller with none of them is refused before the run is read.
  The guard asks for it before the idempotency key is read, because a repeat gets the stored answer without the handler.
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
- Handlers and the store see UUIDs only, and the customer public ids only. `public_ids.go` finds an id by the JSON name of
  its field, and by its Go type where a name is `id` or means several things. A new field or type with an id gets its line
  there; a test names each one without (REST-029). The details of an entry of the Record, and an export of the Record, keep
  the stored UUIDs, because the signature covers them. The wait of a workflow run has the prefix `wfwait` and the wait of
  a job or pipeline run `wait`: `/v2/waits/{wait_id}` takes both. The id of an organization is the one of the sign-in
  service, text both ways.
- The answers about runs (`Run`, `RunSummary` and a page of them, what `GET /v2/runs` and `GET /v2/runs/{run_id}`
  send) skip the walk by reflection: `publicRuns` in `public_ids_runs.go` writes their ids field by field, for the CPU
  and garbage of the most read routes. A field with an id added to `Run`, `RunTarget` or a block of a kind needs its
  line there too: `TestREST029_TheFastPathWritesWhatTheWalkWrites` compares both against each other on drawn values,
  byte for byte, and fails on a field the fast path misses.
- A resource or tag policy finds its resource by the name of a path parameter (`resourceFromRequest`), so a route about
  a job, a pipeline or a run names it as the constants of `path_ids.go` do. A test walks every such route with a policy
  that refuses (REST-572), and fails when a new name turns the policy off.
- A field that the body of a route does not have answers 422 `validation_failed` with its name (`decode.go`). The calls
  of a run ignore one, so an SDK that is newer than the server works with it.
- A NUL character answers 400 in a body, a path or a query of every plane. It is not removed, because that would make
  two values that the caller tells apart the same.
- A new exported error of `internal/domain` needs its row in `errors.go`: `TestDOM095_EveryDomainErrorIsInTheTable`
  fails without it. An error that wraps another comes before it in the table.
- A `PATCH` changes the fields it names, and `null` clears one. A field that cannot be empty carries the tag
  `patch:"set"`, and `null` for it is a 400.
- A list answers a `Page`: `data`, `has_more` and, when there is more, `next_cursor`. An empty one is `[]`.
- A bulk route answers 200 with one entry in `results` for each item of the request, in its order, also when every item
  was refused. An item that failed has `error` with the code and message that the route of one item would answer.
- A bulk route keeps what each item locks until the request commits, so it locks in one order, and
  takes a lock that several items need before the first of them:
  - batch job create: the shared lock on the configuration of each project, the jobs and
    `max_jobs` limit locks by project, then the inserts by project and slug (`specs/batch-create`);
  - bulk replay: the admission lock of the project, the pipeline runs, the dead letters by id, then the run limit locks
    of the pipelines, a pipeline before its sub-pipelines (`runs.Controls.ReplayAll`, `specs/bulk-kinds`);
  - bulk member assign: the member limit lock, then the items (`specs/bulk-item-locks`);
  - bulk cancel by ids: the pipeline runs, those of the steps the runs execute too, then every other run with what is
    unfinished below it (`runs.Controls.CancelAll`, `specs/bulk-kinds`);
  - bulk cancel by filter: the same for runs of jobs (`pipelines.StepCallback.CancelJobRuns`, `specs/lockorder`).

  A new bulk route that locks must say its order here. Locks a start takes inside one item (a
  sub-pipeline after a job step has taken the project's locks, or two parents whose sub-pipelines
  run in opposite order) are not ordered across requests: such a deadlock answers 503 asking for a
  retry.
- A handler must not call the executor or the queue's claim path. Dispatch belongs to `internal/worker`.
- Stored outbound callback URLs (`endpoint_url`, `fallback_endpoint_url`, `webhook_url`, `notify_url`,
  and API key `rotation_webhook_url`) are returned as scheme and host only in job, job version, job batch,
  export, organization, group, API key, and event trigger responses and streams; audit details are
  redacted before they reach logs or dead letters. A saved webhook subscription is therefore tested
  by id (`POST /v2/webhook-subscriptions/{webhook_subscription_id}/test`), which sends to the stored URL with the stored
  secret.
- A route that calls a customer's address and waits for the answer (`POST /v2/webhook-subscriptions/test`,
  `POST /v2/webhook-subscriptions/{webhook_subscription_id}/test`, `POST /v2/jobs/{job_id}/endpoint/verify`) runs outside the
  request transaction (`isCustomerTestCallPath`), so a slow receiver holds no database connection. Its
  reads name the project themselves, and its audit entry commits on its own after the call.
- The sync of an endpoint (`POST /v2/endpoints/sync`, `endpointSyncAPI` in `endpoint_sync.go`) also skips the request
  transaction (`bypassRLSTxBuffer`): it makes the describe call first, then opens a transaction of the project of its
  own (`inSyncTx`, begun as the middleware begins one) for the registration, the jobs, the schedules and the endpoint row, so a
  refusal at the last job rolls the workflows back. Its jobs go through `prepareJob`, `insertJob` and `editJob`, the
  checks and the admission of the job routes. A refusal names its field in `APIError.Field`. The code owns the
  schedules whose names start with `domain.CodeSchedulePrefix` (`endpoint_sync_schedules.go`). They are written last, the
  stored ones in the order of their ids, and only then their Record entries, so a sync takes its locks in the order of
  `specs/schedule-locks`.
- Auth boundaries are non-negotiable: do not weaken the internal secret flow, the SDK JWT run token,
  RBAC, or the SSRF guards of `httputil` for job endpoints.
- A job's secrets go only where a caller with `secrets:write` sent them. Every route that can change where
  the calls of a job go asks `requireSecretsWriteToEdit` (an edit) or `requireSecretsWriteToRunVersion` (a
  trigger, replay or canary of an older version) in `job_endpoints.go`. A secret of any environment counts.
- An environment-bound key cannot hold project-wide administrative scopes (`*`, `api-keys:manage`,
  `rbac:manage`, `projects:manage`, `usage:write`) or `audit:read`, and project-wide RBAC, member, OIDC mapping and policy routes refuse
  one. Creating an environment-bound key also checks that its environment belongs to the key's project.
- What a handler does beyond decode, one call and encode is listed in `testdata/thin_handlers.txt`: imported modules, methods on
  `Server`, functions that reach the store through it, and functions that look at the status of a run. The list only gets
  shorter (`TestHandlersGetThinner`), so a new area is a type of its own over its part of the store.
- A trigger writes no audit entry itself. `askedFor` (`trigger_asked.go`) puts who asked in the created event of the run,
  or in the event of a debounced or batched trigger, and the relay writes the entry from it: one when the trigger
  commits, none when it rolls back or returns an earlier run. Such a trigger calls `markRequestAudited` once it wrote.
- An audit event for a project other than the request's database scope is handed to the audit committer
  after the request ends, so it lands in the target project's chain instead of the caller's transaction.
- Successful request logs are sampled by a server counter, not by a client-supplied request id; logged
  paths, queries and user agents are bounded, and successful health probes are not logged.
- Signed audit exports spool to a temporary file before the signature header is sent, so the HMAC still
  arrives as a header without holding the export in memory.
- `testdata/role_routes.txt` holds which built-in role, member and manager of the organization each operation lets
  in (REST-569). Change an operation or a role, then write it again with `STRAIT_UPDATE_GOLDEN=1` and read the diff.
- What starts something later, such as an event trigger, also asks `requireTrigger` for its target, since nobody is
  asked when it fires. Sending an event asks only `events:send`.
- `handleSendEvents` hands an event to the one send of [triggers](../triggers/README.md), inside the request transaction.
  A 503 with `results` commits that transaction: what worked stays, and the same event again tries only what failed.
- Everything under `/v2/instance/` answers 404 without the internal secret, a wrong method too: a 405 would tell a
  stranger that the path is there.
- An entry without a plane, a permission (or the reason for none), a status or errors stops the server at its
  start, and so does one whose path is not under its plane. A path that takes a UUID has to list `CodeBadRequest`.
- A `Section` gives a prefix middleware of its own, which also runs for a path under it that no route answers. The
  path that is the prefix also answers with a slash at its end, so the prefix of a collection is often a section with
  nothing else in it.
- `testdata/routes.txt` is the approved route table, and `TestRoutes_AreTheApprovedTable` compares the operations with
  it. A route that is not in it yet, or that it has and the server lacks, is in a list of `routes_lists_test.go` that
  only gets shorter. `openapi_words_test.go` refuses the names that the API gave up.
- An operation with `Deprecated` sends the headers Deprecation and Sunset, and has to stay for 12 months.
- New routes need: an entry in the table, a docs page, and a test that hits the real middleware chain.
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
  statement without a scope (DB-025).
- Specs: `db-admission`, `request-keys`, `event-signature`, `row-edit`, `key-hint`, `project-state`, `revoke-barrier`,
  `ratelease`, `auditgroup`, `triggers`, `admission`.

## Changing it

- Add an operation: an `Add` in the `routes_<area>.go` of its area. A new area is a new file, and its function goes in
  the list of `operations` in `routes.go`.
- Rename or move one: change the `Path` of its entry, and the prefix of the `Section` around it. The ID names a
  method of every generated client, so it changes only on purpose.
- Remove one: delete its entry, its handler and its docs page.
- Then write the files made from the table again: `STRAIT_UPDATE_GOLDEN=1 go test ./internal/rest -run REST577`,
  then the scripts `generate:openapi` of `apps/docs` and `generate:api` of `apps/app`. Read the difference of
  `testdata/operations.txt`: it is a change of who may do what.

An endpoint change updates `apps/docs/api-reference`, and the CLI and SDK contract in their repos. A new
setting goes through `internal/config`. A change to authentication or scope building also changes
`docs/architecture/security.md` and `data-and-tenancy.md`.
