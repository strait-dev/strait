# record

The Record: one hash chain per project that holds its audit events. This module owns appending,
verifying, exporting, and trimming the chain. `internal/rest` verifies and exports through it,
`cmd/strait` builds the retention job from it, and `internal/scheduler` runs that job.

## Interface

`Append(ctx, tx, entries...)` is the one way in; one entry is a batch of one. It appends in `tx`'s
transaction when `tx` is bound to one, and in its own otherwise. Entries of one project take
consecutive places at the end of its chain in the order given. It locks each chain's head until the
transaction ends, so append after the other writes of the transaction. The entries are filled with
the stored rows; a failure appends none of them and leaves them as they were.

An entry may carry its id, and an id is in the Record once: appending it again returns
`ErrEntryExists`. A writer that retries gives the id before its first try and reads that error as
already written, because a commit can succeed and still report a failure.

`New(store)` returns a `Log`:

- `Append(ctx, scope, entries...)` is `Append` for one project: it stamps the entries with the
  scope's project and refuses an entry of another.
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

- `Appender`: `store.Queries`, bound to the pool or a transaction, and test fakes. Real.
- `Store`: `store.Queries` and the fakes in this package's unit tests and `internal/rest`. Real.
- `RetentionStore` and `RetentionSettings`: `store.Queries` and the retention fake. Real.

## Edges

Imports `store` and `domain`. Imported by `rest` and `cmd/strait`. `events` forwards new entries to
the log drain without importing this package: it reads them through `store`.

The SQL lives in `internal/store` (`audit_record*.go`). Code that cannot import this module appends
with `store.Queries.AppendAuditEvents`, which is the same append.

## Data

| Table | Holds |
|---|---|
| `record_entries` | one row per entry; `seq` is dense per project and unique |
| `record_heads` | the last `seq`, hash, and key epoch of each chain |
| `record_checkpoints` | signed `verified` and `retention_anchor` marks |
| `record_legal_holds` | ranges that retention must keep |

Reads `audit_signing_keys` and, through `GetRecordRetention`, `retention_record_days` and
`retention_record_forever` of `project_settings`. Writes one `record.appended` event to
`event_outbox` per chain of an append, with the payload `{"first_seq": n, "last_seq": m}`, both
inclusive. The event relay's own appends of run entries use `AppendAuditEventsUnannounced`, which
writes no event: the relay forwards what it stored to the log drain itself. `store.RecordAppended.Range` also reads the `{"seq": n}` of an event written before the
range.

## How it works

1. An append prepares every entry's data, then locks the heads of the batch's chains with one
   statement, in project order. Each entry takes the next `seq` after the one before it.
2. `entry_hash` is SHA-256 over every field of the entry, each length-delimited, including the
   previous entry's hash. `signature` is an HMAC of `entry_hash` under the chain's current key,
   which is the one `audit_signing_keys` holds. The statement that locks the head reads the stored
   key with it, and a process remembers only what a stored key opens to.
3. One statement inserts the entries, one moves the heads, and one writes the outbox events. They
   commit with the change they record. A batch on existing chains costs the same statements
   whatever its size.
4. Verification reads anchor, head, and entries in one statement and walks them in `seq` order. It
   reports the first fork, gap, wrong `prev_hash`, wrong hash, or wrong signature, then checks that
   the chain ends where the head and the last `verified` checkpoint say.
5. A trim locks the head, picks the longest run from the start that is older than the cutoff and
   not held, writes a `retention_anchor` with the last removed hash, calls `record_trim`, and
   appends `audit.retention_trimmed`, all in one transaction. The cutoff is counted from the database
   clock, so a process whose clock is off trims nothing early.
6. The outbox relay reads the announced ranges and hands the entries to the log drain after it
   commits.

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
- `seq` is the order of the chain. `created_at` is the clock of the node that appends, read under
  the head lock, so it follows `seq` only as far as the clocks of the nodes agree: an entry of a
  node whose clock is behind can carry an earlier time than the entry before it. Readers that page
  by `created_at` can then show two entries in the other order, and verification does not compare
  times. A trim still removes only a prefix: it stops before the first entry, in `seq` order, that
  is not older than the cutoff. Entries of one batch are at least a microsecond apart.
- Two batches that share chains lock them in the same order. A chain created while a batch is
  locking can be taken out of order, and PostgreSQL then aborts one of the two. The writers of
  multi-project batches, the API's audit drainer and the event relay, then append one entry at a
  time.
- The API's audit drainer gives each event its id when it queues it. An event it deadletters keeps
  that id, and replaying the row appends nothing when the Record already holds it.
- The API's audit drainer waits up to 20 ms for more events when its batch holds fewer than 64, so
  a burst takes one append, one head lock and one set of round trips instead of one per event. An
  entry therefore appears in the Record up to 20 ms after its event is queued; the queue is in
  memory either way, and a shutdown ends the wait and appends what is queued.
- While the database is away (no connection, or a server that is starting, stopping, read-only or
  out of disk) the API's audit drainer keeps its batch and tries it again until it is written, and
  the events behind it wait in the queue, so the chain keeps their order. Their `created_at` is the
  time of the write. Only an event the Record refuses goes to the deadletter table, after its
  retries. A shutdown ends the wait, and an event that neither table takes by then is logged whole
  and counted in `strait_audit_events_dropped_total`. The worker plane's group commit
  (`internal/workers/audit_group.go`) does the same through `store.HoldForAuditDatabase`, without the
  deadletter table: an event of its own that the Record refuses is logged whole and counted.
- The hash covers `data` as `jsonb` returns it, not as it was sent.
- The log drain is best effort. It buffers in memory, so an entry can be lost between the relay's
  commit and delivery. The chain is the durable copy; export it to fill a gap.
- The chains of soft-deleted and purged projects are not trimmed.
- No API creates or releases a legal hold. A hold is a row in `record_legal_holds`.
- Changing `INTERNAL_SECRET` changes the hidden-value hashes of new entries, so they no longer
  match older ones for the same value.
- The chain model in `specs/record` covers concurrent batch appends, the ranges they announce,
  crashes, trims, and verification. `specs/record-keys` covers which key signs an entry while
  transactions roll back and processes run with different `INTERNAL_SECRET` values.
- **The entries of the event relay and of runs are not in every index.** The relay writes two entries for
  each run as `system:events` (`store.RecordRelayActor`). The index of the actors leaves those out, and the
  index of the subjects holds only the entries with no `run_id`; a run is found by its `run_id`. A new read
  by actor or by subject has to name the same condition, as `recordFilter` in `internal/store` does, or
  Postgres reads the whole chain.

## Testing

Unit tests use fakes of `Store`, `RetentionStore`, and `RetentionSettings`. `*_integration_test.go`
runs against PostgreSQL, including tampering with direct SQL and the application role's privileges.
Scenario ID prefix: `REC`.

## Changing it

- A new column in `record_entries` goes into the hash (`recordEntry.hash`) and its binding test,
  and needs a new canonical version once entries exist in a released deployment.
- A new audit action needs its constant in `domain` and a call site.
- An export format change updates `internal/rest`, its OpenAPI, and
  `apps/docs/concepts/audit-logging.mdx`.
- A change to the append, trim, or verify statements needs a look at `specs/record`.
