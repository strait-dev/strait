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

Done when `migrate status` lists the new migration as applied, both files are in the commit,
and the integration tests pass.
