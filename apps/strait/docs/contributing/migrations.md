# Migrations

Schema changes are embedded SQL files in `apps/strait/migrations`, applied in order on startup
(or by hand with the commands below). `internal/migrationlint` flags statements that are
dangerous on a live database.

## Rules

- Ship every migration as a pair: `NNNNNN_name.up.sql` and `NNNNNN_name.down.sql`.
- The `down` file leaves the schema as it was before `up`: it drops what `up` created and
  creates nothing that did not exist.
- Leave applied migrations as they are. A fix to an old migration is a new migration.
- Put a `CREATE INDEX CONCURRENTLY` alone in its own file. Postgres refuses it inside the
  transaction a multi-statement file runs in.
- Only `000306_pgque_vendor` creates or changes the `pgque` schema. Other migrations leave the
  PgQue tables as that file installed them.

## How the runner behaves

`store.RunMigrations` applies the files and `MIGRATION_MODE` picks what it does:

| Mode | Database behind the binary | Database ahead of the binary |
|---|---|---|
| `auto` | Applies the pending files, one process at a time under the driver's advisory lock | Serves |
| `validate` | Refuses to start and names the first missing migration | Serves |
| `manual` | Refuses to start at the version check, naming the first missing migration | Serves |

A database ahead of the binary is the normal state while old instances run after an additive
migration, so it never blocks startup.

A file runs as one transaction. When it fails, Postgres rolls back the whole file, the runner
resets the recorded version to the last good migration, and a corrected file applies on the next
run. A file with a statement that cannot run in a transaction (`CONCURRENTLY`, `VACUUM`,
`COMMIT`) can fail partway, so the runner leaves the dirty marker and every later start refuses
until an operator resolves it.

## The drill

`TestMigrationDrill_UpDownUp` applies every migration, rolls back every migration after the
PgQue install, and applies them again. The schema after the second `up` must equal the schema
before the rollback. Down files before the PgQue install are frozen history and are not run.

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

The linter reports migrations numbered above `migrationlint.BaselineCutoff`. The migration
drill (`go test -tags integration -run 'TestMigrationDrill|TestMigrationRoundtrip_EveryMigration' ./internal/migrationlint`)
rolls each of those migrations back and forward on a real Postgres and requires the schema to
match: a `down` file that leaves a column default, index or constraint behind fails it.

Done when `migrate status` lists the new migration as applied, both files are in the commit,
and the integration tests pass.

## Statements the linter refuses

In a folder that holds the baseline file `000001_extensions_pgque.up.sql`, every `up` file
numbered above `migrationlint.BaselineCutoff` also follows these rules.

| Rule | Refused | Write instead |
|---|---|---|
| `add-foreign-key-without-not-valid`, `add-check-without-not-valid` | A foreign key or `CHECK` added to an existing table without `NOT VALID` | Add it `NOT VALID`, then `VALIDATE CONSTRAINT` in a later migration |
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
