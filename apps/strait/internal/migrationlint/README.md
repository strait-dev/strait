# migrationlint

The safety linter for SQL migrations. It reads the `NNNNNN_name.up.sql` files and fails the build on
statements that block or rewrite a table on a live database: an index built without `CONCURRENTLY`,
`SET NOT NULL`, a column default that rewrites the table, `VACUUM FULL`, a table lock, a rename, and
others. It also checks that every `up` has a `down`. `cmd/migrationlint` runs it in CI; no server code
imports it.

## Interface

- `Run(w, dir, cutoff) int`: lints a migrations folder, prints findings, and returns the exit code CI
  reads (non-zero on any finding). `cmd/migrationlint` takes `-dir` and `-cutoff`.
- `LintFile(name, content) []Violation`, `LintDir(dir)`, `LintPairs(dir)`: the lower levels.
- `Rule` constants name each check (`create-index-non-concurrent`, `alter-set-not-null`,
  `add-column-not-null-default`, `drop-column`, `vacuum-full`, `lock-table`, `rename-table`,
  `unpaired-migration`, and the rest in `lint.go`); `Violation` carries file, line, rule and message.
- `BaselineCutoff` (10): the number of the last baseline migration. Findings apply only above it,
  except a `Violation` marked `AnyNumber` (`big-table-foreign-key`).

## Hides

The statement splitter and lexer; the linter needs no SQL parser.

## Seams

None.

## Edges

Imports the standard library and `samber/lo`. Imported by `cmd/migrationlint`.

## Data

Reads `apps/strait/migrations/*.sql`. No tables.

## How it works

1. `Run` lists the `.up.sql` files above the cutoff and splits each into statements.
2. Each rule matches a statement pattern. Migrations written on the v2 baseline also follow the extra
   rules in `rules_v2.go`: hot tables (updated on every run) keep their storage settings, and big tables
   carry no foreign keys because retention deletes children first. A rule reads the tables and the
   constraints of the whole file: a table the file creates is empty, and a constraint the file adds
   cannot be validated in it. Comments are removed and `public.` and quotes are dropped first.
3. A migration may opt out of the safety rules with a comment `-- safety-ok: <reason>`. The reason is
   required: an empty `-- safety-ok:` does not bypass.

## Invariants and gotchas

- The baseline migrations create every table on an empty database, where nothing can block, so they
  are exempt from the rules about live tables. A big table with a foreign key is reported there too,
  because the rule is about the schema that results. Never edit a historical migration to satisfy the linter; write a new pair.
- A finding means the statement is dangerous on a live database, not that it is wrong. Fix it with the
  safe form (`CREATE INDEX CONCURRENTLY`, add the column nullable and backfill, `NOT VALID` then
  `VALIDATE`), or opt out with a `safety-ok` reason a reviewer accepts.
- `shippedFindings` in `rules_v2.go` names the applied migrations that broke a rule before the rule
  existed, with the reason each may stay. A new migration never joins it: it uses `safety-ok`.
- `CREATE INDEX CONCURRENTLY` cannot run inside a transaction, so it goes alone in its own file
  ([migrations](../../docs/contributing/migrations.md)).

## Testing

Unit tests cover each rule with passing and failing statements. Integration tests apply the final
schema to a real database and check retired names (`final_schema_retired_names_integration_test.go`).
`migration_rows_integration_test.go` applies the migrations of the release that is not out yet up, down and up on a
database with rows: no row is lost and no table that grows with the runs or events is written anew.

## Changing it

A new rule adds a `Rule` constant, a pattern, a unit test for each side, and a line in
`docs/contributing/migrations.md`.
