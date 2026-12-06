# Migrations

Schema changes are embedded SQL files in `apps/strait/migrations`, applied in order on startup
(or by hand with the commands below). `internal/migrationlint` flags statements that are
dangerous on a live database.

## Rules

- Ship every migration as a pair: `NNNNNN_name.up.sql` and `NNNNNN_name.down.sql`.
- Leave applied migrations as they are. A fix to an old migration is a new migration.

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
