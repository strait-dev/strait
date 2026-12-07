# record

The Record: one hash chain per project that holds its audit events. This module owns appending,
verifying, exporting, and trimming the chain. `internal/api` verifies and exports through it,
`cmd/strait` builds the retention job from it, and `internal/scheduler` runs that job.

## Interface

`New(store)` returns a `Log`:

- `Append(ctx, scope, entry)` adds the entry to the end of the scope's chain and fills it with the
  stored row. It joins the caller's transaction when the store is bound to one, and opens its own
  otherwise. It locks the chain's head until the transaction ends, so append after the other
  writes of the transaction.
- `Verify(ctx, scope, checkpoint)` checks the whole chain. With `checkpoint` it also records how
  far the chain verified. An error means the check could not run; a broken chain is a result with
  `Valid` false and `BrokenAtID`.
- `Export(ctx, scope, request, fn)` passes matching entries to `fn` in `seq` order. `Limit` bounds
  one page, and `ExportPage.Next` continues it. `To` is required.

`Log` has no method that edits or removes an entry. `ParseCursor` checks a cursor before a request
does any work (`ErrInvalidCursor`).

`NewRetention(store, settings, defaultDays).Run(ctx)` trims every chain past its retention.
`RetentionDays(setting, defaultDays)` is the window it applies, zero to keep every entry:
`defaultDays` is the shortest window of the deployment, so a project setting can only lengthen it, a
project that keeps forever is never trimmed, and a `defaultDays` of zero or less turns the job off.
The platform chain uses `defaultDays`. `ValidateRetentionDays` accepts 0 or `MinRetentionDays` (365)
up to `domain.MaxAuditRetentionDays` (`ErrRetentionOutOfRange`).

Entry data is prepared before it is hashed:

- A field named in `AuditEvent.HiddenFields` (a dot-separated key path) is stored as
  `hmac-sha256:<hex>` under a key of the project, or as `[hidden]` when no signing key is set.
- A string that has the shape of a known secret is replaced by `[redacted:<shape>]`, and the data
  lists the shapes under `_redacted`.
- Data over 64 KB is replaced by a marker with `_truncated`, the sizes, and `full_sha256`.

Required config: `INTERNAL_SECRET`, from which the signing keys derive. Verification fails with an
error when no signing key is configured.

## Hides

The hash and signature encoding, the head lock, signing keys and their rotation epochs, checkpoint
and anchor rows, how a trim picks its boundary, and the nil project that holds platform entries.

## Seams

- `Store`: `store.Queries` and the fakes in this package's unit tests and `internal/api`. Real.
- `RetentionStore` and `RetentionSettings`: `store.Queries` and the retention fake. Real.

## Edges

Imports `store` and `domain`. Imported by `api` and `cmd/strait`. `events` forwards new entries to
the log drain without importing this package: it reads them through `store`.

The SQL lives in `internal/store` (`audit_record*.go`). Code that cannot import this module appends
with `store.Queries.CreateAuditEvent`, which is the same append.

## Data

| Table | Holds |
|---|---|
| `record_entries` | one row per entry; `seq` is dense per project and unique |
| `record_heads` | the last `seq`, hash, and key epoch of each chain |
| `record_checkpoints` | signed `verified` and `retention_anchor` marks |
| `record_legal_holds` | ranges that retention must keep |

Reads `audit_signing_keys` and, through `GetRecordRetention`, `retention_record_days` and
`retention_record_forever` of `project_settings`. Writes one
`record.appended` event to `event_outbox` per entry.

## How it works

1. An append prepares the data, locks the head, and takes `seq = head + 1`.
2. `entry_hash` is SHA-256 over every field of the entry, each length-delimited, including the
   previous entry's hash. `signature` is an HMAC of `entry_hash` under the chain's current key.
3. The entry, the new head, and the outbox event commit with the change they record.
4. Verification reads anchor, head, and entries in one statement and walks them in `seq` order. It
   reports the first fork, gap, wrong `prev_hash`, wrong hash, or wrong signature, then checks that
   the chain ends where the head and the last `verified` checkpoint say.
5. A trim locks the head, picks the longest run from the start that is older than the cutoff and
   not held, writes a `retention_anchor` with the last removed hash, calls `record_trim`, and
   appends `audit.retention_trimmed`, all in one transaction.
6. The outbox relay reads announced entries and hands them to the log drain after it commits.

## Invariants and gotchas

- The chain of a purged project is removed whole by `record_purge_project`, called by
  `store.PurgeRecordBatch` on a `strait_purge` connection; the platform chain gets an
  `audit.record_purged` entry. A legal hold keeps it. See
  [retention and purge](../../docs/architecture/data-and-tenancy.md#retention-and-purge).
- The application role has no UPDATE or DELETE on `record_entries` and cannot call
  `record_purge_project`. `record_restrict_role` sets its privileges; run it again after any broad
  grant on all tables or functions. `record_grant_purge_role` sets the purge role's.
- `record_trim` and `record_purge_project` are the only deletes. `record_trim` refuses a range
  with no anchor, with an entry younger than 364 days, or under a legal hold, and a transaction
  scoped to another project.
- An append waits at most 20 seconds for the head when the session sets no `lock_timeout`.
- `created_at` is stamped under the head lock, so time order follows chain order. Trimming relies
  on that to remove only a prefix.
- The hash covers `data` as `jsonb` returns it, not as it was sent.
- The log drain is best effort. It buffers in memory, so an entry can be lost between the relay's
  commit and delivery. The chain is the durable copy; export it to fill a gap.
- The chains of soft-deleted and purged projects are not trimmed.
- No API creates or releases a legal hold. A hold is a row in `record_legal_holds`.
- Changing `INTERNAL_SECRET` changes the hidden-value hashes of new entries, so they no longer
  match older ones for the same value.
- The chain model in `specs/record` covers concurrent appends, crashes, trims, and verification.

## Testing

Unit tests use fakes of `Store`, `RetentionStore`, and `RetentionSettings`. `*_integration_test.go`
runs against PostgreSQL, including tampering with direct SQL and the application role's privileges.
Scenario ID prefix: `REC`.

## Changing it

- A new column in `record_entries` goes into the hash (`recordEntry.hash`) and its binding test,
  and needs a new canonical version once entries exist in a released deployment.
- A new audit action needs its constant in `domain` and a call site.
- An export format change updates `internal/api`, its OpenAPI, and
  `apps/docs/concepts/audit-logging.mdx`.
- A change to the append, trim, or verify statements needs a look at `specs/record`.
