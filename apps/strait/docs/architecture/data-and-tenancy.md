# Data and tenancy

How Strait keys its rows, what builds the schema, and how one project's rows stay invisible to
another.

## Ids

An id that Strait creates is a UUIDv7, stored as `uuid`. The column defaults to `uuidv7()`, and
code that needs the id before the insert generates a v7 itself. UUIDv7 values sort by creation
time, so a new row lands at the end of its index.

- A missing reference is `NULL`, never `''`. Go keeps `""` for "none": write it with
  `dbscan.NilIfEmptyString` and read it through a `*string` or `COALESCE(col::text, '')`.
- A filter that Go may leave empty is written
  `($1::text = '' OR col = NULLIF($1::text, '')::uuid)`.
- An array parameter that holds ids is cast `::uuid[]`.
- PostgreSQL rejects a value that is not a UUID with SQLSTATE `22P02`, so a malformed id fails
  the statement instead of matching no row. The API answers such a request with `400`: the pool
  tracer `store.MalformedIDTracer` records the refusal and `malformedIDMiddleware` replaces the
  server error. A worker message with such an id is logged and dropped. An empty value is a bug
  in Strait and stays a `500`.
- Some tables must hold rows that have no project: the Record and audit tables (an
  internal-secret action that spans projects) and `webhook_deliveries` (a delivery with no parent
  row). They store the nil UUID. No project can have it, and no tenant policy matches it. The
  audit store turns it back into `""` on read, so key derivation never sees it.

### Columns that stay text

| Why | Columns |
|---|---|
| Someone else issues the value | `organizations.external_ref`, `org_id` outside `projects` and `org_members`, `user_id`, audit `actor_id`, `request_id` and `trace_id`, `workers.id`, `worker_tasks.worker_id`, `run_attempts.worker_id`, `known_actors.id`, idempotency and event keys |
| A process names itself | `workers.gateway_id`, `worker_tasks.gateway_id` and `engine_id` |
| The pipeline engine builds the id from other values | `run_waits.id`, `webhook_deliveries.event_trigger_id` |
| A version id is built from the pipeline id and version | `pipeline_versions.id` |
| Version ids are short random strings | `version_id`, `runs.version_id`, `runs.pipeline_version_id` |
| One column names rows of several kinds | `resource_id`, audit `shard_id` |

### Primary keys that are not a UUIDv7 `id`

- Rows keyed by what they describe have no `id` of their own, for example `run_slots`
  (`run_id`), `project_settings` (`project_id`) or `endpoint_circuit_state` (`endpoint_url`).
- Append-only queue ledgers use a `bigint` sequence, because readers resume
  from the highest value they saw.
- The tables listed above whose `id` is text.

`internal/store/schema_conformance_integration_test.go` reads the catalog and holds the full
lists. A new table gets `id uuid DEFAULT uuidv7()` unless it belongs to one of these groups.

## The baseline

The schema starts from eleven files in `apps/strait/migrations`, one per area, which build every
table on an empty PostgreSQL 19 or newer. [Migrations](../contributing/migrations.md) lists
the files and the rules for changing the schema.

## Project and environment

Every tenant row has `project_id`, which is `NULL` only for an organization budget and a device code
that is not approved yet. A table is either project-level, its rows
belonging to the whole project, or environment-level.

An environment-level table has `environment_id`. `NULL` means the whole project: a project-wide
caller sees the row, and a key bound to an environment does not. A value pins the row to that
environment. Only `connections` requires it, because a job may have no environment, and giving such
a row a default environment would widen what a bound key reaches. The third column of the table
says where the value comes from:

- `required`: the writer names the environment, and the column is `NOT NULL`.
- `caller's`: the environment the writer names or is bound to.
- `job's`: the job the row belongs to. When the job moves to another environment, a trigger on
  `jobs` moves these rows with it, in the same transaction.
- `run's`: the run the row was written for. It keeps the environment the run was created in.
- `parent's`: the row the entry hangs off, such as a pipeline, a channel or a log drain. The notes
  in the table name the order when a row can have several.

The statement that inserts a row also fills `environment_id`, from the same job, run or parent row
it already reads, so it costs no extra round trip.

Only the configuration tables have a foreign key to `environments`, on `(project_id,
environment_id)` so that a row cannot name an environment of another project. Deleting an
environment deletes its connections, secrets, log drains, notification channels, webhook
subscriptions, support grants and deployment versions. It is refused while a job or a pipeline is in it. Run,
queue, ledger and history tables have no foreign key: a cascade would delete spend history, and a
refusing key would keep an environment from ever being deleted. Their rows keep the id of a deleted
environment, which no bound key can name.

`internal/store/schema_tenancy_integration_test.go` (DB-050) reads the catalog and this table, and
fails until a new table with `project_id` is in both.

### What a bound key reaches

A request's read, update or delete of these rows takes a `TenantScope`, and with a bound `Scope` the
statement adds `environment_id = $env` (`inEnvironment` in `internal/store/scope.go`). That covers
jobs, runs, pipelines, pipeline runs, batch operations, deployment versions, notification channels
and deliveries, webhook deliveries, workers, worker tasks and the exports. A project scope adds
nothing, so its statements read as before.

- A run is judged by `runs.environment_id`, never by its job's: a job that moves leaves its runs
  where they were. Child, lineage and dead letter lists filter on the run's column in SQL.
- An action that runs an old run again (replay, reschedule, resume, restart, an event that wakes
  its wait) uses the job as it is now, so it also checks the job's environment
  (`requireRunJobReach`). A key that does not see the run gets `404`; one that sees it but not the
  job gets `403`. Pipeline run actions answer the same way (`pipelineRunActionError`).
- A step run follows its job run. A pipeline run pinned to one environment can hold a step run of
  another once the step's job has moved, so `ListStepRunsByPipelineRunScoped` leaves it out for a
  bound scope (`stepRunInEnvironment`).
- A pipeline or pipeline run pinned to another environment is not found. One that is the project's
  is reached only when every step's job is in the key's environment (`internal/access`), and a
  list shows a bound key only pinned rows.
- Each environment has its own promoted deployment per label. A promote by a project-wide caller
  demotes every one of that label; a bound key demotes only its own.
- A worker id is refused to another environment while its worker is live or has open tasks.
- A notification channel pinned to an environment is sent only the events of that environment. An
  alert about the whole project, such as a budget or an anomaly, goes only to project-wide
  channels.
- Webhook subscriptions, log drains, analytics, the Record and cost budgets refuse a
  bound key altogether, reads included. Whoever lets a bound key create a subscription or a drain
  has to filter its fan-out by environment in the same change.
- An event source and a job group belong to the project. A bound key cannot create, change or
  delete an event source, and is refused job groups.
- An event subscription has no column of its own: it is in the environment of the job or pipeline
  it starts (`subscriptionTarget` in `internal/store/event_sources.go`). A bound key lists and
  deletes those of its environment, lists the project's, and deletes a project-level one only when
  everything it starts is in its environment (`requireOwnEventSubscription`).
- `GET /v2/stats` counts only the runs of the environment for a bound key
  (`GetQueueStatsScoped`).

`environment_isolation_integration_test.go` (DB-050) reads the catalog, drives each of these tables
from a second environment, and names why every other table with `environment_id` is not read by a
bound key.

| Table | Level | `environment_id` | Why |
|---|---|---|---|
| `api_keys` | environment | caller's | A key may be bound to one environment; `NULL` is a project-wide key. |
| `approval_routes` | environment | caller's | Who answers the approvals of one environment; `NULL` applies to all of them. |
| `connections` | environment | required | A signed-in account belongs to one environment. |
| `deployment_versions` | environment | caller's | A deploy made by a key of one environment. |
| `events` | environment | caller's | The environment of a sender bound to one; `any_environment` says that it reaches all. |
| `jobs` | environment | caller's | A job is in one environment, or in none and then belongs to the project. |
| `log_drains` | environment | caller's | Log forwarding. A bound key is refused, so every drain belongs to the project. |
| `notification_channels` | environment | caller's | Alert settings of one environment. A pinned channel hears only its own. |
| `secrets` | environment | caller's | A value of one environment; `NULL` applies to all of them. |
| `support_grants` | environment | caller's | A support key opens the debug bundles of one environment; `NULL` is every environment. A bound key is refused. |
| `webhook_subscriptions` | environment | caller's | A customer endpoint. A bound key is refused, so every one belongs to the project. |
| `workers` | environment | caller's | The environment the connection key of the worker is bound to. |
| `pipelines` | environment | caller's | A pipeline pinned by the key that created it. |
| `workflows` | environment | caller's | A code-first workflow, made by the registration of a key bound to the environment, or of none. |
| `worker_signing_secrets` | environment | caller's | The encrypted secret that signs the workflow calls to workers whose key is of this environment, or of no environment. |
| `workflow_endpoints` | environment | caller's | The address that runs workflows, registered by the same key. |
| `batch_buffer` | environment | job's | Triggers waiting for one job. |
| `batch_operations` | environment | job's | A bulk request on one job. |
| `canary_deployments` | environment | job's | A traffic split of a job. A pipeline split takes the pipeline's, else the caller's. |
| `debounce_pending` | environment | job's | A trigger waiting for one job. |
| `endpoint_health_scores` | environment | job's | How the calls to an endpoint of one project go. The columns are computed from its key, which holds a hash of the URL. |
| `enqueue_outbox` | environment | job's | Nothing writes it, and retention empties it. A trigger inserts its run directly. |
| `enqueue_outbox_history` | environment | job's | The consumed rows of `enqueue_outbox`. |
| `job_memory` | environment | job's | Memory of one job. |
| `job_slos` | environment | job's | A target for one job. |
| `job_versions` | environment | job's | A copy of the job row. |
| `run_stats` | environment | job's | Totals of one job. |
| `runs` | environment | job's | The environment of the job at trigger time; the run keeps it. A pipeline run takes the pipeline's, else the caller's, else the parent pipeline run's. |
| `schedules` | environment | job's | A schedule of one job, pipeline or workflow. It takes the environment of its target and moves with it. |
| `trigger_keys` | environment | job's | A trigger is deduplicated within its environment. |
| `approvals` | environment | run's | A request for a person to let one run go on. |
| `billing_cost_events` | environment | run's | The cost of one run. |
| `cost_holds` | environment | run's | A budget hold on one run. |
| `cost_reservations` | environment | run's | Money reserved for one run. |
| `log_drain_feed` | environment | run's | Entries waiting for the log drains. |
| `run_attempts` | environment | run's | An attempt of one run. |
| `run_cost_owed` | environment | run's | A cost debt of one run. |
| `run_parked` | environment | run's | One run held back from the queue. |
| `run_slots` | environment | run's | The environment of the running run. |
| `run_waits` | environment | run's | The environment of the run that waits. |
| `timers` | environment | run's | A deadline of one run, pipeline step, approval or event wait. |
| `webhook_deliveries` | environment | run's | A delivery about one run, else its event wait, job or subscription. |
| `worker_tasks` | environment | run's | One run handed to a worker. |
| `workflow_cleanups` | environment | run's | The cleanup run of an ended workflow run, which has its parent's environment. |
| `workflow_run_waits` | environment | run's | The environment of the workflow run that waits. |
| `approval_decisions` | environment | parent's | The approval it answers. |
| `event_export_dead` | environment | parent's | The outbox event that could not be exported. |
| `event_outbox` | environment | parent's | The environment of the change; `NULL` for a change to the project. |
| `log_drain_cursors` | environment | parent's | The drain whose position it is. |
| `notification_deliveries` | environment | parent's | The channel it was sent through. |
| `record_entries` | environment | parent's | The environment the action touched; `NULL` for a project action. |
| `pipeline_dead_letters` | environment | parent's | The pipeline run of the failed step. |
| `pipeline_simulations` | environment | parent's | The pipeline. |
| `pipeline_versions` | environment | parent's | The pipeline. |
| `workflow_versions` | environment | parent's | The workflow. |
| `approval_settings` | project | none | Approval rules of the project. |
| `audit_events_deadletter` | project | none | Entries on their way into the project Record. |
| `audit_signing_keys` | project | none | The Record is one chain per project. |
| `big_value_refs` | project | none | One owner of a large value: a run, a step or an event, which has the environment. |
| `big_values` | project | none | A large value, read and written only through an owner, which has the environment. |
| `cli_device_codes` | project | none | A sign-in picks a project, not an environment. |
| `cost_budgets` | project | none | A limit on an organization, a project or a job. |
| `environments` | project | none | The environments themselves. |
| `event_sink_owed` | project | none | What a sink of the event relay did not get, by the event's id; the event has the environment. |
| `event_sources` | project | none | An inbound event source is shared by the project. |
| `idempotency_keys` | project | none | A replayed API request is matched across the project. |
| `job_groups` | project | none | A folder that may hold jobs of several environments. |
| `oidc_claim_mappings` | project | none | Roles are granted per project. |
| `project_member_roles` | project | none | Roles are granted per project. |
| `project_rate_limits` | project | none | One enqueue bucket per project. |
| `project_roles` | project | none | Roles are defined per project. |
| `project_settings` | project | none | Limits and retention of the project. |
| `project_tombstones` | project | none | A deleted project. |
| `record_checkpoints` | project | none | The Record is one chain per project. |
| `record_heads` | project | none | The Record is one chain per project. |
| `record_legal_holds` | project | none | A hold keeps the whole chain. |
| `resource_policies` | project | none | Access is granted per project. |
| `tag_policies` | project | none | Access is granted per project. |
| `usage_daily` | project | none | Usage totals of the project. |
| `usage_leases` | project | none | Metered allowance of the project. |
| `pipeline_policies` | project | none | Pipeline policy of the project. |
| `pipeline_undo_waits` | project | none | The run whose undo a held pipeline run waits for; the run has the environment. |
| `workflow_run_steps` | project | none | The saved steps of a workflow run; the run has the environment. |
| `webhook_url_approvals` | project | none | A webhook URL a project admin approved, kept as its hash. |
| `webhook_url_reviews` | project | none | A row for each project that reviews new webhook URLs. |
| `project_webhook_secrets` | project | none | The encrypted secret that signs the job webhooks and event wait webhooks of the project. |
| `workflow_run_pauses` | project | none | A paused workflow run; the run has the environment. |
| `project_event_counts` | project | none | How many events the project keeps stored, for its stored-events limit. |

An index of a table with `project_id` leads with it, and an index of an environment-level table
leads with `(project_id, environment_id)`. A list that a project-wide caller pages in time order
keeps its `(project_id, ...)` index, with a partial index on `(project_id, environment_id, ...)`
beside it for bound keys. `schema_indexes_integration_test.go` lists the exceptions, under why.

## Row level security

A tenant table has `ENABLE` and `FORCE ROW LEVEL SECURITY` and one tenant policy, from `000010_rls` or
from the migration that adds the table. A policy shows a row when the row's project is `rls_project_id()`, which reads
`app.current_project_id`, or when `rls_platform()` is true: `app.platform_scope` is `on` and no
project is set. No role carries a default for either setting.

| `app.current_project_id` | `app.platform_scope` | Rows a tenant policy shows |
|---|---|---|
| A project's UUID | Anything | That project's rows |
| Never set, or empty | `on` | Every row |
| Never set, or empty | Anything else | None |
| Anything else, including the nil UUID | Anything | None |

Superusers and roles with `BYPASSRLS` skip every policy. A table with a `project_id` carries this
policy unless `isolationNoPolicy` in `internal/store/isolation_harness_test.go` says why it does
not, and a new table may not join that list without a reason. One table is on it:

- `cli_device_codes`: a device code is created before any project exists and is approved from
  whichever project the approving user picks, by a code the user types. Its project id is a value
  the approval writes, not the tenant that owns the row, so a project policy would refuse the
  create. The row is reached by the hash of its secret code and expires in minutes.

`cost_budgets` has a policy of its own. A budget of the whole organization has no project, and a
project session shows it when the project belongs to that organization (`org_id` of the budget is
the `org_id` of `rls_project_id()`); a project session writes only rows of its own project, and an
organization budget is written from the platform scope. `TestRLSOrganizationBudgetsReachTheirProjects`
holds this, and `TestRLSEveryPolicyBlocksCrossProjectWrites` tries an insert, an update and a delete
of another project's row on every table that has a policy.

Policies are the second layer. Store queries for a tenant also filter by `project_id`.

`TestRLSAnotherProjectReachesNoRow` (DB-023) takes every table with a `project_id` and a policy from the catalog. With the
application role, another project reads, changes and deletes no row of the owner and adds none for a third project, and the owner cannot give a row away.

### Tables of events and deliveries

Every table below has the tenant policy, unless the last column says otherwise.

| Table | Who writes it | Note |
|---|---|---|
| `webhook_subscriptions`, `notification_channels`, `log_drains` | A request, in its project | What a customer sets |
| `webhook_deliveries`, `notification_deliveries` | The relay, or the transaction that makes the change | A worker claims them in the platform scope. A delivery with no parent row has the nil project, which no project session sees |
| `log_drain_feed`, `log_drain_cursors` | The relay and the log drain worker | The cursor holds the position of a drain and how its sends go |
| `event_sink_owed` | The relay, in the platform scope | Ids of an event and the sink that missed it |
| `webhook_url_reviews`, `webhook_url_approvals` | A request of a project admin | The trigger that holds a delivery back reads them with the rights of the writer. Who may write the delivery may read the review of its project |
| `support_grants` | A signed-in admin of the project | A support key is looked up by its hash in the platform scope, and the read of the bundle then has the project of the grant |
| `endpoint_health_scores` | The executor | `project_id` and `environment_id` are computed from the key, so no writer can name another project. A key of another form is refused |
| `delivery_pause` | The internal secret routes | No `project_id` and no policy. At most one row, for the whole installation, with no data of a project |
| `event_export_batch` | The relay that holds the fence | No `project_id` and no policy. At most one row, with the ids of events and runs of many projects and nothing else of them |

The last two are open to every session of the application role. What keeps a request away from them is that no route of a
project reads or writes them.

### How a statement gets its scope

Statements reach each [pool](../../../docs/configuration/environment-variables.mdx#connection-pools)
through a `store.ScopedPool`, which runs them under the scope their context names.

| Context | Scope |
|---|---|
| `store.ProjectScopedContext(ctx, id)` | The statement or transaction names `id` |
| `store.PlatformContext(ctx, reason)` | Every project |
| Neither | What the pool's sessions have: every project on the dispatch, timer and background pools, nothing anywhere else |

The last scope put on a context wins. A scope is named by `set_config(..., true)` as the first
statement of the same implicit or explicit transaction, so it ends with the statement and never
stays on a connection that a pooler hands to someone else. `store.SetProjectContext` names a project
on a transaction that other code opens, and `EnterPlatformScope` lifts one transaction to every
project.

The dispatch, timer and background pools connect with `app.platform_scope=on` as a startup parameter, to
`DATABASE_DIRECT_URL` when it is set. `DATABASE_PLATFORM_URL` names a role that has the setting, for a
database that refuses the parameter. Only an `api` process may reach PostgreSQL through a
transaction-mode pooler, which carries no startup parameters and no session state, and it needs
`DATABASE_DIRECT_URL` (`internal/config` refuses the rest). Below
16 `DB_MAX_CONNS` one pool serves every path without the parameter, and platform work names the
scope statement by statement. The server refuses to start unless each pool's sessions reach every
project exactly when its class says so (`CheckPoolScope`).

Where a statement that spans projects runs:

| Path | Runs on |
|---|---|
| API requests, pipeline progression they drive | The background pool |
| API key and run token lookups | The request's own pool, so authentication never waits on background work |
| Usage and backpressure, which every path calls | The request's own pool; the API pool outside a request |
| Analytics reads and the anomaly monitor | The analytics pool |
| Dispatch, timer and background work | Its own pool |

A request that creates runs (a single, bulk or pipeline trigger, or an event send) has the trigger pool
for its own, and every other request the API pool. `markTriggers` in `internal/rest` puts a
`store.TriggerContext` on the first kind, and everything the request does then goes there, so it never
holds a connection of one of the two pools while it waits for the other
([specs/path-pools](../../specs/path-pools/README.md)). The two pools are about the same size
(`internal/store/pool_split.go`): a run costs one trigger, and its SDK calls (heartbeats, checkpoints,
the completion) are requests of the API pool, so a small API pool refuses them under a burst of
triggers the trigger pool accepts.

- A request runs under the caller's project. The internal secret naming no project, and an
  organization route of a caller naming none, span projects (`databaseScope` in `internal/rest`). A
  request with neither reaches no tenant row.
- Background work spans projects: the executor, the scheduler's loops and sweeps, the pipeline
  processor, the event relay, webhook, notification and log drain delivery, the audit writer,
  startup checks and health and metric samples. Work for one known project inside them names it
  where that is possible.
- A worker session on the gRPC plane runs under the project of its API key. The key is looked up
  under the `credential` reason, because the project is what the lookup finds, and every statement
  after it (registering, leases, the reads and writes behind a result, the disconnect cleanup) runs
  under that project, so a session reaches no row of another project even where a statement names
  a run or a task by id alone. A key that names no project opens no session. Only the server's own
  sweeps of connected workers keep the `worker_stream` platform reason. `TestIntegration_WorkerPlane_ProjectScopedSession`
  runs a whole session as the application role with no platform pool.
- Looking up an API key or a run token spans projects, because the project is what the lookup finds.
  The API may guess a key's project to read its quota with the key (`keyProjectHints`), but the
  project of a request always comes from the key row: a guess that differs is dropped, never applied
  and never loaded (`specs/key-hint`).

### Reads and writes of a request

- A write (any method but `GET`, `HEAD` and `OPTIONS`) runs in one request transaction that names
  the project first and commits when the response is below 500.
- A request that triggers one job run takes its project's enqueue token before that transaction
  begins (`admitEnqueueBeforeTx`), only when the caller holds `jobs:trigger`. A bucket row locked
  until the request commits would run one project's triggers one at a time, each holding a pool
  connection while it waits, and the pool would read full. `strait_api_enqueue_admissions_total`
  counts the outcomes: `admitted`, `throttled` and `error`.
- A read opens no transaction. `store.ContextWithReadScope` makes each statement travel behind the
  `set_config` of its context's scope in one batch, which PostgreSQL runs as one implicit
  transaction. A read that names no project sees nothing.

A read has no transaction for a failed statement to abort, so the scope remembers the failure
(`ReadScope.Failure`). A handler that answers success anyway gets a 500, or a 429 when the
failure is worth a retry, and `strait_api_ignored_read_failures_total` counts it. A missing row
is not a failure, and an error answer the handler chose is kept.

Under a read scope `SetProjectContext` and `EnterPlatformScope` return `ErrReadScopeFixed` outside
a transaction, because a change would not reach the next statement. `store.ContextAcrossProjects`
widens one read of an organization, such as its API key list, after the caller's access has been
checked.

What adds up an organization asks for the `organization` platform reason through
`acrossOrganization`, whatever project the request is held to: the counts behind the limits on
environments, log drains, cron schedules and webhook subscriptions, and the organization lists of
runs and jobs. A count held to the caller's project would let each project take the limit again.
The statement filters to the organization's projects itself.

`platformAccess` in `internal/store/scoped_access_test.go` lists every function that asks for the
platform scope, and the test fails when one is added or removed. `internal/crash/scope_test.go`
runs the server as the application role, with one pool and with the policies armed to raise on a
statement that has no scope.

The transaction of a writing request begins with its first statement (`store.BeginRequestTx`), which is
also when it takes its connection. The
`BEGIN`, the `set_config` that names the project and that statement are one pipeline, in that order,
so no statement reaches a table before the transaction names the project. If one of them fails, the
server runs none of those after it.

Row level security is a guard against a missing filter, not against someone who holds the role's
password: any session may set either setting.

A write that takes a project scope names that project itself. `forWrite` in
`internal/store/scoped_write.go` sends each of its statements in one batch that sets
`app.current_project_id` to the scope's project, runs the statement and puts the caller's setting
back, so it costs no round trip. It adds only what the session lacks: a request transaction (begun
by the scoped pool or marked with `store.TxScopedTo`, which the transaction follows through
`SetProjectContext` and the platform scope) already names the project, so a write for it sends
nothing extra; a transaction of another project names the project and puts its own back, and a
transaction the scoped pool began with no scope names none, so it puts back the empty project; a
transaction that knows nothing (one begun on a pool that is not the scoped pool, or one that took a
scope statement the transaction cannot follow) saves, binds and restores; a statement outside a transaction names
the project and needs no restore, since its batch is its own transaction. A trigger runs 16
statements and 3 `set_config` calls, 1 of them naming the project. It holds whatever the context says, which is how an organization
key or the internal secret acts on a sibling of the project its request transaction names, and a
write cannot be sent without it: a database that cannot batch is refused. `TestScopedWritesBind`
fails for a scoped method that writes without it. A write that takes its project as a plain
`projectID` string binds it the same way with `q.boundTo(projectID)`, and the same test fails for one
that does not. A method may stay unbound only if it appears in `takesProjectUnbound` in
`internal/store/scoped_write_test.go` with the reason (a device code, a sweep that spans projects,
the cron fire claim that joins its caller's transaction), or run on the binding of a caller listed in
`boundByCaller`, whose callers the test checks.

A write that carries its project in a struct, such as a worker, a job, a run or a delivery, binds
it with `q.forRecord(ctx, record.ProjectID)`, and the same test fails for one that does not. The
record is data, not authority, so `forRecord` compares it with the project the context names: a
context that names another project refuses the write with `ErrScopeMismatch` before the database
sees it, and a context that names none (or the platform) binds the record's project. Without that
comparison the policy's `WITH CHECK` would only repeat what the record says. An empty project is
left alone. A write by id that carries no project, such as a status update, still gets its scope
from the context.

### The application role

`strait_grant_app_role` (migration `000011`) gives a role everything the server does while it runs:
rows in `public`, the queue's functions, and index rebuilds. The role owns no table and may create
none, so partitions are added and dropped through `event_outbox_add_partition`,
`enqueue_outbox_history_add_partition` and `outbox_drop_partition`, and PgQue's maintenance through
`queue_maint_*`. It is not a member of `pgque_admin`, which may create objects in the schema PgQue's
own functions resolve names in. It cannot remove a PgQue dead letter event less than 7 days old:
`queue_purge_dead_letter` clamps its cutoff, and PgQue's replay and unsubscribe functions, which
also delete them, are the administrator's. Runtime DDL added later needs a function of this kind;
`TestGrantedAppRole` exercises what the server does as such a role.

A partition does not inherit the row level security of its table, and the role has the rights of every table on it.
The functions that add a partition therefore give it the policy of its table (`fence_partition`, migration `000143`),
and a new function of this kind must do the same: `TestACC241_PartitionsCarryTheFenceOfTheirTable` fails on a
partition the role reaches without a policy. A session that cannot see the rows of a partition would take it for
empty, so a drop looks for rows in the platform scope.

### The dashboard's role

`strait_setup_dashboard_role` (migration `000011`) creates the schema `strait_dashboard`, makes the
given role its owner and sets it as that role's `search_path`, so the dashboard's sign-in tables are
created there. The role has no grant on a Strait table, and the application role has none on that
schema. PgQue's schema is closed to roles outside `pgque_reader` and `pgque_writer` (`000001`);
upstream PgQue lets every role read it. The server reads no dashboard table, and the dashboard
reaches Strait only through the API.

## Organizations

An organization is a row in `organizations`. Its `external_ref` is the id the sign-in system
gives, which is the id the API takes and events carry; `projects.org_id` and
`org_members.org_id` point at the row's UUID. The row is written with the first project or
member that names the reference. A role in a project goes only to a member of its
organization, and removing the member ends every role and grant they hold in its projects.

## The scoped store

A converted query takes the tenant it runs for as a value, right after the context, and puts it
in its own `WHERE` clause or inserted row. It gives the same answer with row level security on
or off. `internal/store/scope.go` holds the types. Their fields are private and no method
changes them, so a scope cannot be widened after it is built.

| Scope | Reaches | Built by |
|---|---|---|
| `ProjectScope` | One project, for tables that belong to a project | `NewProjectScope` |
| `Scope` | One environment of one project | `NewScope` |
| `OrgScope` | The projects of one organization, listed by id | `ResolveOrgScope`, after the caller's right to the organization is checked |
| `SystemScope` | Every project, for a named background job | `NewSystemScope`, never from request handling |

Environment, secret and connection queries take a `TenantScope`, which is a `ProjectScope` or a
`Scope`, and with a `Scope` they reach that one environment. Job groups, idempotency keys,
project settings and projects belong to the whole project, so their queries take only a
`ProjectScope`. `ProjectOnly` turns a `TenantScope`
into a `ProjectScope` and refuses a `Scope` with `ErrEnvironmentNotAllowed`.

- A constructor refuses an empty id, and a query refuses the zero value of a scope, with
  `ErrMissingScope` and without sending anything.
- A query refuses a scope's project or environment id that is not a UUID, or is the nil UUID,
  with `domain.InvalidIDError` before sending anything. The API answers `400`.
- A row owned by another project or environment is reported as not found, with the same error
  as an id that does not exist.
- An insert fills `project_id` from the scope (`Stamp`) and fails with `ErrScopeMismatch` when
  the row already names another one.
- Environments, secrets, connections and job groups of a deleted project are not found, its
  environment variables and job secrets do not resolve, and nothing new is written into it. An
  `OrgScope` from `ResolveOrgScope` leaves deleted projects out.
- Pause, resume and statistics of a job group touch only jobs and runs of the scope's project,
  even if a row of another project points at the group.

The scoped queries are the ones for projects, project settings, environments, secrets,
connections, job groups, job memory, idempotency keys, organization members, the organization lists of runs
and jobs, and the event relay's outbox queries, which run under a
`SystemScope` except where they write or look up rows of one project. A request's writes to
jobs, runs, pipeline runs, their step runs, event triggers and API keys are scoped too, and a run
token's calls are held to the project of the token's run: the API's store has only the fenced forms of those calls, so a handler has no unfenced call to fall back to. A request that has a project reads a
run, job, pipeline, pipeline run or webhook subscription by id inside that project, and a key
bound to one environment reads runs and jobs of that environment; an internal-secret request that
named no project reads by id, and writes under the project of the row it has checked. The reads
under a pipeline or a pipeline run (its steps, the steps of a version, its versions, the active
versions and the step runs of a run) take the project of the parent row the handler has checked. A job's health, its dependencies and the cached dependency list read inside the job's project. Webhook deliveries and the audit entry read by id take the caller's project, and a request with no project is refused with `400` instead of reading by id. So do the lists of a project's pipelines, pipeline runs and dead letter queue, and the reads of its log drains, event sources, workers, API keys, notification channels and notification deliveries. The lists of a project's runs and event triggers, its roles, members, policies and audit entries, its deployment versions and pipeline policy, and its analytics, cost and approval statistics read inside the caller's project too, and a deleted project reads none of them. A read the API serves for a project the engine, the scheduler, a worker or notification also reads keeps its plain-id form for that caller. The
scheduler, the executor and the pipeline engine reach those tables by id. The other tables take
plain ids and rely on their `project_id` filters and the policies above. `internal/store/isolation_harness_test.go` reads
the catalog, drives each scoped table from a second project, and names every table that is not
scoped yet. A new table with `project_id` goes into one of its two lists.

## Transactions

`Queries.RunInTx` runs a function in a transaction and passes it a `Queries` bound to that
transaction. When PostgreSQL ends the transaction with a serialization failure (`40001`) or a
deadlock (`40P01`), `RunInTx` rolls back and runs the function again, at most three more times,
with a jittered delay. If the last attempt fails too, the error is a `TxConflictError` that
matches `ErrTxConflict`. Any other error is returned after one attempt. A `RunInTx` inside an
open transaction joins it and does not retry, because the outer transaction owns the retry. The
function may run more than once, so it must have no effect outside the database.

## Connection pools

A process has one pool per path, so that a path that holds every connection cannot stall the
others. `store.PlanPools` splits `DB_MAX_CONNS` between them, and `cmd/strait/pools.go` gives each
path its own `store.Queries`, queue and pipeline engine.

| Pool | What runs on it |
|---|---|
| `api` | HTTP requests other than the ones below, and the usage meter |
| `trigger` | the requests that create runs: single, bulk and pipeline triggers, and event sends |
| `dispatch` | the executor's claims, heartbeats and completions, the gRPC worker plane, pipeline progression, the queue ticker of the engine that leads it |
| `timer` | what is due at a time: step timers, the release of scheduled runs, the fires of schedules |
| `background` | the scheduler's other loops, the event relay, webhook, notification and log drain delivery, samplers |
| `analytics` | `/v2/analytics`, cost and anomaly queries |
| `locks` | the sessions of the scheduler's leader locks, and nothing else |

A path a mode has no pool for runs on the background pool: an `engine` has no `api`, `trigger` or
`analytics` pool, a `gateway` only `dispatch` and `background`, and an `api` node no `dispatch` or `timer`
pool. Only a process with a scheduler has `locks`, and a budget under 16 connections is one pool beside it. `poolsOfMode` in `internal/store` is the one place that says which. The
database health check runs on one further connection, outside the budget (`connectProbeDatabase`).

- Leader locks have a pool of their own because a pass keeps its lock session while it takes other
  connections. Out of one pool, loops can each hold the first and wait for the second forever
  ([specs/lock-sessions](../../specs/lock-sessions/README.md)). A pass must not take a second
  leader lock: `store.EnterLeaderPass` refuses one asked for on the pass's context with
  `ErrNestedLeaderLock`, and panics in a test binary. Housekeeping passes, which can run for minutes
  (`Job.Long`: retention, index and partition upkeep), take at most half of what the schedule leader and the
  queue ticker leave, so the loops that run every second find a session. Those two keep a session for as
  long as they lead, so an engine needs at least three (`config.DBResidentLockSessions`).
- A lock session whose network dies silently does not hold its lock for ever. The holder pings the
  session every 5 s and stops leading, with `ErrLockSessionLost`, when a ping fails or takes 5 s;
  the session also has `idle_session_timeout` of 20 s, which the pings renew, so the server frees
  the lock 15 to 20 s after the network died and a standby leads about a second later
  (`store.LockSessionLiveness`, [specs/leader-failover](../../specs/leader-failover/README.md)).
  The holder stops before the server frees the lock because the lease is longer than two ping
  intervals and a ping timeout. Every leader is held to this: all scheduler loops take their lock
  through `RunWithAdvisoryLock`, and the outbox relay and the timer leader, which keep their locks in
  sessions of their own, ping and lease them with the same numbers (`store.OutboxListener`,
  `store.TimerSession`). A test lists every lock
  a loop takes and runs each against a session that goes silent, and another fails for a session
  advisory lock taken anywhere else.
- An admission lock is taken with two integers (`store.ProjectAdmissionLockKey`). PostgreSQL keeps
  that lock space apart from the bigint one every other advisory lock uses, so a project's key can
  only meet another project's, which makes the two wait for each other and nothing more.
- Moving a read to the analytics pool (`store.ContextReadingFrom`) keeps its read scope, so row
  level security applies there as it does on the `api` pool.
- Only the dispatch queue claims. The other queues of the process tell it about a new route
  (`PgQueConfig.OnNewRoute`), so a run does not wait for its list of routes to expire.
- The paths share one `pipelines.DefinitionCache`, because a pipeline version never changes. A path
  that misses while another is loading the same version waits for that load.
- New code takes the store of the path it runs on. A request handler that must not wait behind
  other requests is not a reason to use the `dispatch` or `background` pool.

### Load shedding on the request pools

The `api`, `trigger` and `analytics` pools each have a gate and a sampler of their own
(`internal/rest/db_pool_gates.go`), so a full pool refuses only the requests that run on it. The
`dispatch` and `timer` pools serve no requests: the executor claims less while its pool is slow, and
timers wait for a connection.

`dbBackpressure` (`internal/rest/db_admission_gate.go`) holds reads and writes each to a share of their
pool: `DB_BACKPRESSURE_READ_OCCUPANCY_THRESHOLD` for GET, HEAD and OPTIONS, and
`DB_BACKPRESSURE_OCCUPANCY_THRESHOLD` for everything else, rounded up to a whole connection. A request
over its share waits in line for a slot for at most `DB_BACKPRESSURE_MAX_WAIT` and is then shed with a 429.
A read on the `analytics` pool waits up to 2 seconds instead: the analytics page sends three reads at
once to a pool of two or three connections. Every line holds at most 32 requests for each slot. The queue is the way overload is absorbed: the pool never holds more than the shares
allow, so the database sees the same number of concurrent statements as before and a request pays a
short wait instead of an error.

- A slot is held from admission to the first byte of the response, so a stream does not keep one.
  A write buffers its response until after commit, so its slot covers the transaction.
- A request is shed without waiting when the line is already too long to drain within the wait
  (queue length times the moving average of the hold time, over the slots) or when the pool's
  acquire wait is over `DB_BACKPRESSURE_ACQUIRE_WAIT_THRESHOLD`. A pool that is still opening connections
  counts each connect as a wait, so nothing is shed for the wait until it has opened them all.
- `Retry-After` is that drain estimate in whole seconds, from 1 to 30.
- `strait_db_backpressure_shed_total` is labeled by `reason` (`occupancy`, `queue_depth`,
  `acquire_wait`), `class` and `pool`. `strait_db_admission_wait_seconds` and
  `strait_db_admission_queue_items` show the wait and the line.

## The event outbox

A change that others react to is written to `event_outbox` in its own transaction, and a relay delivers it after the commit.
[Events and sinks](events-and-sinks.md) describes the outbox, the sinks and what is kept. Reads of the outbox follow the
rules above. An insert is also allowed from a session that never set a project, because capture triggers fire for every
writer (`000011_events_outbox`).

## Retention and purge

The scheduler runs eight background deletes and the project delete alert
(`internal/scheduler/retention.go`). Each holds an advisory lock, works in short transactions, and
lists what is due before it takes one project at a time.

| Job | Every | Does |
|---|---|---|
| `retention_runs` | 5 minutes | Deletes finished runs past their project's retention, with their child rows, 500 runs in a transaction, then finished pipeline runs with their steps, 100 in a transaction |
| `retention_events` | 10 minutes | Deletes inbound events past their project's `retention_events_days` (7 to 30, 30 by default), 2,000 in a transaction |
| `retention_deliveries` | 10 minutes | Deletes webhook deliveries (`delivered`, `dead`) and notification deliveries (`delivered`, `failed`) made more than 30 days ago, 2,000 in a transaction |
| `sweep_keys` | 5 minutes | Deletes expired idempotency keys, job memory, and CLI device codes |
| `sweep_engine` | 15 minutes | Deletes ready-event rows of runs that ended more than 7 days ago, parked rows of runs that left the queue, PgQue dead letter events older than 7 days, health scores of endpoints no call has touched for 30 days, and `run_stats` rows past their retention (50 hours for the five-minute buckets, 31 days and an hour for the hourly ones) |
| `sweep_buffers` | 15 minutes | Deletes debounce rows and batch items more than 24 hours past their fire time |
| `announce_project_deletes` | 1 minute | Tells the operator of new project deletes |
| `purge_project` | 1 hour | Deletes projects deleted more than 30 days ago, then their Records, 1000 rows in a transaction |
| `retention_deployments` | 1 hour | Deletes deployments that did not change for 90 days, 200 in a transaction. The active one of each label stays, and so do the one it replaced and the one it was rolled back from |
| `purge_connections` | 1 hour | Deletes connections revoked more than 30 days ago |

A project keeps finished runs for `retention_runs_days` (30 by default), counted from
`finished_at`. Dead-letter runs follow the same number unless `retention_dead_letter_days` is set.
The deployment's `run_retention_days` limit caps both. Pipeline runs follow `retention_runs_days` too;
for a project with no settings row, `PIPELINE_RETENTION` (30 days) stands in. Whatever those say, a run
is kept while:

- it finished less than 24 hours ago, so its idempotency key may still answer with it,
- its job's `dedup_window_secs` or rate limit window still counts it,
- the pipeline run it belongs to is unfinished,
- it is a replay and the run it replays still exists: the replay is the only record that a dead letter was
  replayed (`specs/replay-retention`).

A pipeline run is kept while it is being undone and while a run below it is left: a job run of one of
its steps or of its undo, or a child pipeline run. So it goes after its members.

A job objective (`job_slos`) is read from the runs table, so its window is capped by
`retention_runs_days`: a longer window is refused when the objective is created, and shortening
retention afterwards shortens what each evaluation reads.

A debounce or batch window is at most 24 hours, so a buffered trigger is due within a day of
arriving. One still buffered a day after that was never going to start (its job is disabled, its
project is over a limit, or its poller keeps failing); the sweep drops it and logs a warning.
`specs/debounce` models the sweep against new triggers and the poller.

The retention of runs and of inbound events waits while the
[analytics export](events-and-sinks.md#retention) is more than 6 hours behind. The runs of a deleted project are kept until the
purge, so a revived project has them all.

A delete is announced from `project_tombstones`, so one made with SQL is heard of too. In one
transaction that holds the platform chain's head, `store.AnnounceProjectDelete` checks that the
delete still stands and has no entry, and appends `project.delete_requested`, so two schedulers
announce it once and a delete after a revive is announced again. The warning log and the
`OPERATOR_ALERT_WEBHOOK_URL` call follow the commit, so a crash between them leaves the entry
without them. `specs/delete-alert` models the sweep.

A run deleted by retention, by a job delete or by a dead-letter purge takes every row that hangs off
it (`runDeleteSQL`). Its ready-event and parked rows stay for `sweep_engine`.

The purge deletes children before parents and the project row last. Its first transaction sets
`projects.purge_started_at`, and a project that has it is not revived. It takes the project's cost
budgets, holds, reservations and recorded costs; the organization's own budgets stay.

The Record goes after the project row, whatever the project's record retention says. Only the
`strait_purge` database role may call `record_purge_project`, the one way a chain is removed; the
application role cannot. The scheduler calls it over a pool of its own from `DATABASE_PURGE_URL`,
and without that variable it keeps the Records and logs how many wait. The role also appends to the
Record, and reads no entry. A superuser or the owner of the tables is not held back by this, so the
application must connect as neither.

`record_purge_project` refuses unless the project row is gone, the database saw the soft delete at least 29 days ago, no legal hold is open,
and the transaction is scoped to the project. `project_tombstones` holds the two times and is
written by a trigger on `projects` alone, so setting `deleted_at` in the past opens nothing. The
function removes entries 1000 at a time, then the head, checkpoints, released holds, signing keys,
and undelivered entries. The transaction that empties a chain appends `audit.record_purged` to the
platform chain with the seq and hash the chain ended at. A held chain stays until the hold is
released, and record retention leaves a purged chain alone.

A new table with a `project_id` joins the purge in `internal/store/project_purge.go`;
`TestPurgeCoversEveryProjectTable` fails until it does. `big_values` is kept: the purge only releases its rows, and the
sweep deletes each one after its object.

## The Record

Each project has one hash chain of audit events in `record_entries`, with its tail in
`record_heads`. Every entry is written by one batch append, `record.Append`
(`store.Queries.AppendAuditEvents` for modules that do not import `internal/record`); one entry is
a batch of one.

- A batch locks the head of each of its chains once, in project order, builds the entries in
  memory, inserts them in one statement, and moves the heads. The number of statements does not
  grow with the batch.
- It writes one `record.appended` outbox event per chain, except the event relay's own appends,
  which forward their entries to the log drain directly. The payload is the inclusive range
  `first_seq` to `last_seq`, and the event relay reads that range to forward the entries to the log
  drain.
- A head stays locked until the transaction ends, so an append is the last write of a transaction.

[`internal/record`](../../internal/record/README.md) has the rest.

## Big values

A payload or result lives in its row up to `domain.InlineValueLimit` (256 KB). A larger one lives in object storage, and
the run keeps a reference in `payload_ref` or `result_ref`: the object key, the size and the SHA-256, with the column of
the value itself `NULL`. Nothing above `domain.MaxValueSize` (10 MB) is accepted. Without `BLOB_S3_BUCKET` there are no
such values, an upload is refused, and everything inline stays in its row.

- With a bucket, the server stores what arrives inline over the limit: the payload of a trigger, also in bulk, and of a
  spawned or continued run, the payload and the result of a step of a pipeline, and the result of any other run. Triggers
  that a debounce or batch window holds, events, rescheduled payloads and the payload of a pipeline run stay inline.
- A step of a pipeline keeps a large output as `output_ref`, and an undo step keeps what it undoes as `original_output_ref`.
  Each is an owner of its own, so the output outlives the job run and a retry can take it over.
- Who may read a run may download its payload and its result (`GET /v2/runs/{run_id}/payload`, `/result`), as a file that
  no browser renders.
- Customer code uploads and reads a value with its run token (`internal/rest/run_values.go`). The bytes pass through the
  server, so nobody gets a link to the bucket, and the access ends with the token.
- An answer over HTTP is a reference when it has the content type `dispatch.ValueRefContentType`, and over a worker
  stream when it sets `output_ref`. The run takes the value, with its size and hash checked, before it ends.
- A run has the value of its payload and of its result, and what it uploaded. Any other key is not found, whoever owns it.
- Each owner (a run or a step) has a row in `big_value_refs`. The statement that deletes runs removes
  theirs, for retention, a job delete and dead letters. The delete of a pipeline run or a pipeline does it for its steps, and
  the project purge for everything. The sweep (`big_value_sweep`)
  deletes the object when no owner is left.
- A run and its replay share the value. A spawned child or a continued run gets a copy.
- A row of `big_values` outlives its run and its project until the sweep has deleted the object.

The bucket must have no lifecycle rule for current objects. A rule counts from the upload, and nothing bounds how long a
value stays in use: a run can be open for months and is then kept for its retention.

[`internal/bigvalue`](../../internal/bigvalue/README.md) has the order of the writes and what a crash leaves behind.
