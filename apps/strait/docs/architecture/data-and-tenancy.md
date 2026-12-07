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
- Two tables must hold rows that have no project: the audit tables (an internal-secret action
  that spans projects) and `webhook_deliveries` (a delivery with no parent row). They store the
  nil UUID. No project can have it, and no tenant policy matches it. The audit store turns it
  back into `""` on read, so signatures and lock keys never see it.

### Columns that stay text

| Why | Columns |
|---|---|
| Someone else issues the value | `org_id`, `user_id`, audit `actor_id`, `request_id` and `trace_id`, `workers.id`, `worker_tasks.worker_id`, `known_actors.id`, idempotency and event keys |
| The workflow engine builds the id from other values | `event_triggers.id`, `webhook_deliveries.event_trigger_id`, `workflow_step_approvals.id` |
| A snapshot id is built from the workflow id, version and step | `workflow_versions.id`, `workflow_version_steps.id` and `workflow_version_id` |
| Version ids are short random strings | `version_id`, `job_runs.job_version_id`, `workflow_runs.workflow_version_id` |
| One column names rows of several kinds | `resource_id`, audit `shard_id` |

### Primary keys that are not a UUIDv7 `id`

- Rows keyed by what they describe have no `id` of their own, for example `job_run_state`
  (`run_id`), `project_quotas` (`project_id`) or `endpoint_circuit_state` (`endpoint_url`).
- Append-only queue and run ledgers use a `bigint` sequence, because readers resume from the
  highest value they saw.
- The tables listed above whose `id` is text.

`internal/store/schema_conformance_integration_test.go` reads the catalog and holds the full
lists. A new table gets `id uuid DEFAULT uuidv7()` unless it belongs to one of these groups.

## The baseline

The schema starts from ten files in `apps/strait/migrations`, one per area, which build every
table on an empty PostgreSQL 18 or newer. [Migrations](../contributing/migrations.md) lists
the files and the rules for changing the schema.

## Row level security

The tables named in `000010_rls` have `ENABLE` and `FORCE ROW LEVEL SECURITY` and one tenant
policy each. The policy compares the row's project with `rls_project_id()`, which reads the
`app.current_project_id` setting.

| Setting | Rows a tenant policy shows |
|---|---|
| A project's UUID | That project's rows |
| The empty string | Every row |
| Never set | None |
| Anything else, including the nil UUID | None |

The API sets it on each request's transaction, and `store.SetProjectContext` sets it on a
transaction that other code opens. Superusers and roles with `BYPASSRLS` skip every policy.

Policies are the second layer. Store queries for a tenant also filter by `project_id`.

## Big values

A payload or result lives in its row up to `domain.InlineValueLimit` (256 KB). Above that it
lives in object storage and the row keeps a reference: the object key, the size and the SHA-256.
Nothing above `domain.MaxValueSize` (10 MB) is accepted. `store.BigValues` is the only code that
places and reads such values, over the `store.BlobStore` seam: `store.S3BlobStore` for S3 and
compatible stores, run over `store/blobfake` in tests. No table has a reference column, and no
server code builds a `BigValues`.

- `Put` uploads before it returns the reference, so no row can point at an object that was never
  written. Call it before the transaction that writes the row. A rollback leaves an object that
  no row refers to.
- `Put` tags each object `retention=<days>`, and the bucket's lifecycle rules delete by that tag.
  Nothing else deletes objects. A rule counts from the upload and row retention counts from when
  the record finishes, so a rule must expire later than its tag value.
- Keys are `values/<project id>/<uuidv7>`. `Get` refuses a key outside the caller's project as
  not found, without calling object storage.
- `Get` returns the whole value or an error. `*BigValueUnavailableError` means the object cannot
  be read (it wraps `ErrBlobNotFound` when it is gone), and `*BigValueIntegrityError` means its
  size or hash differs from the reference.
