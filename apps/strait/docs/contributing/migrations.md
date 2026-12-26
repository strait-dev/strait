# Migrations

Schema changes are embedded SQL files in `apps/strait/migrations`, applied in order on startup
(or by hand with the commands below). `internal/migrationlint` flags statements that are
dangerous on a live database.

## The history

Files `000001` to `000011` are the baseline: they build the whole schema on an empty database,
one file per area. [Data and tenancy](../architecture/data-and-tenancy.md) says how its tables
are keyed and isolated.

| File | Holds |
|---|---|
| `000001_extensions_pgque` | `pgcrypto`, the vendored PgQue SQL, and Strait's `queue_*` functions over it |
| `000002_projects_access` | projects, environments, API keys, roles, project settings |
| `000003_jobs` | jobs, versions, groups, secrets, canaries |
| `000004_runs` | runs, queue tables, the enqueue outbox, workers |
| `000005_pipelines` | pipelines and their runs and steps |
| `000006_events_sinks` | event sources and triggers, webhooks, notifications, log drains |
| `000007_audit` | the audit chain |
| `000008_usage` | usage meters and cost tables |
| `000009_insights_bundles_misc` | SLOs, health scores, statistics |
| `000010_rls` | row level security policies |
| `000011_events_outbox` | the event outbox, its capture triggers, and its relay fence |

New migrations are numbered after the baseline. `migrations/v1/` holds the history of Strait
v1. It is frozen: it is not embedded in the binary, nothing applies it to a deployment, and its
files are never edited. There is no in-place upgrade from a v1 database; the runner refuses one,
so point the binary at a new, empty database.

## Rules

- Ship every migration as a pair: `NNNNNN_name.up.sql` and `NNNNNN_name.down.sql`.
- The `down` file leaves the schema as it was before `up`: it drops what `up` created and
  creates nothing that did not exist.
- Leave applied migrations as they are. A fix to an old migration is a new migration.
- Put a `CREATE INDEX CONCURRENTLY` alone in its own file. Postgres refuses it inside the
  transaction a multi-statement file runs in.
- Only `000001_extensions_pgque` creates or changes the `pgque` schema. Other migrations leave
  the PgQue tables as that file installed them.

## How the runner behaves

`store.RunMigrations` applies the files and records the version in the `strait_migrations`
table. `MIGRATION_MODE` picks what it does:

| Mode | Database behind the binary | Database ahead of the binary |
|---|---|---|
| `auto` | Applies the pending files, one process at a time under the driver's advisory lock | Serves |
| `validate` | Refuses to start and names the first missing migration | Serves |
| `manual` | Refuses to start at the version check, naming the first missing migration | Serves |

A database ahead of the binary is the normal state while old instances run after an additive
migration, so it never blocks startup.

Before it applies or validates anything, the runner (and `strait migrate`) refuses:

- A database URL on a connection pooler port (`6432` or `6543`). Migrations hold a session
  advisory lock, which a transaction pooler does not keep. They connect to `DATABASE_DIRECT_URL`
  when it is set, and to `DATABASE_URL` otherwise.
- A server older than PostgreSQL 19, the only release Strait supports.
- A database that holds the Strait v1 version table. The startup check refuses it in `manual`
  mode too.

A file runs as one transaction. When it fails, Postgres rolls back the whole file, the runner
resets the recorded version to the last good migration, and a corrected file applies on the next
run. A file with a statement that cannot run in a transaction (`CONCURRENTLY`, `VACUUM`,
`COMMIT`) can fail partway, so the runner leaves the dirty marker and every later start refuses
until an operator resolves it.

## The drill

`TestMigrationDrill_UpDownUp` applies every migration, rolls every migration back, and applies
them again. The rollback must leave an empty database, and the schema after the second `up`
must equal the schema before the rollback.

## Steps

1. Create the pair:

   ```bash
   cd apps/strait && go run ./cmd/strait migrate create <name>
   ```

2. Write the `up` and `down` SQL. The `down` file undoes exactly what `up` did.
3. Apply it and check the status:

   ```bash
   cd apps/strait && go run ./cmd/strait migrate up
   cd apps/strait && go run ./cmd/strait migrate status
   ```

4. Run the integration tests, since every schema change touches the store:

   ```bash
   cd apps/strait && go test -tags integration ./...
   ```

5. Lint the migrations the way CI does. It prints `file:line [rule] message` and the statement
   for each finding and exits 1 when there is any:

   ```bash
   cd apps/strait && go run ./cmd/migrationlint -dir migrations
   ```

The linter reports migrations numbered above `migrationlint.BaselineCutoff`, the last baseline
file. The baseline creates every table from zero, so rules about live tables do not apply to it.
`big-table-foreign-key` is about the schema that results, so it is reported for a baseline file
too. A foreign key kept on a big table until a later phase carries `-- safety-ok: <reason>`.
`TestMigrationRoundtrip_EveryMigration` rolls each migration back and forward on a real Postgres
and requires the schema to match, so a `down` file that leaves a column default, index or
constraint behind fails it. `TestSchemaConformance` in `internal/store` pins the key and
reference types of every table.

Done when `migrate status` lists the new migration as applied, both files are in the commit,
and the integration tests pass.

## Statements the linter refuses

In a folder that holds the baseline file `000001_extensions_pgque.up.sql`, every `up` file
numbered above `migrationlint.BaselineCutoff` also follows these rules.

| Rule | Refused | Write instead |
|---|---|---|
| `add-foreign-key-without-not-valid`, `add-check-without-not-valid` | A foreign key or `CHECK` added to an existing table without `NOT VALID` | Add it `NOT VALID`, then `VALIDATE CONSTRAINT` in a later migration |
| `validate-in-same-migration` | `VALIDATE CONSTRAINT` in the file that adds the constraint. The file is one transaction, so the lock of the first statement is held for the scan | The `VALIDATE` in a later migration |
| `add-constraint-builds-index` | A unique, primary key or exclusion constraint added to an existing table, or a new column with one | `CREATE UNIQUE INDEX CONCURRENTLY` in its own file, then `ADD CONSTRAINT ... USING INDEX` |
| `add-column-not-null-without-default` | A new `NOT NULL` column without a default, which fails on a table with rows | The column without `NOT NULL`, then a batched backfill |
| `truncate` | `TRUNCATE` of a table the file did not create | A delete in batches |
| `alter-column-type` | `ALTER COLUMN ... TYPE` | A new column, a batched backfill, and a code switch |
| `alter-type-add-value` | `ALTER TYPE ... ADD VALUE` beside other statements | The statement alone in its own file |
| `drop-table` | `DROP TABLE` of a table the file did not create | Stop using the table in one release and drop it later, annotated |
| `add-column-volatile-default` | A new column with a volatile default, `serial`, identity or a generated value | The column without it, `SET DEFAULT`, and a batched backfill |
| `pgque-schema` | A change to an object of the `pgque` schema | The PgQue update step. Calling a `pgque` function is fine |
| `hot-table-settings` | `RESET` of autovacuum or fill factor, or autovacuum off, on a hot table | `SET` new values |
| `big-table-foreign-key` | Any foreign key on a big table such as runs, run events or the outbox | A check in the application, with retention deleting children first |
| `tenant-index` | An index on a table with `project_id` that does not start with it | `project_id` as the first column |

The hot and big tables are listed in `internal/migrationlint/rules_v2.go`.

Two kinds of index on a tenant table cannot start with `project_id`: a lookup by secret hash,
made before the project is known, and a scan that claims queued work across projects. Mark the
statement with `-- tenant-index: secret-hash` or `-- tenant-index: queue-scan`.

A statement that a reviewer has accepted carries `-- safety-ok: <reason>`, which silences every
rule for that statement. The reason says why it cannot block or break a running process.
