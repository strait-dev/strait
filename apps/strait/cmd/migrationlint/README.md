# cmd/migrationlint

Command line for [`internal/migrationlint`](../../internal/migrationlint/README.md): it fails when a
migration holds a statement that is dangerous on a live database.

## Interface

`go run ./cmd/migrationlint [-dir migrations] [-cutoff N]` from `apps/strait`. It prints each finding and
exits 1 when there is one, so CI fails the change. `-cutoff` defaults to the last baseline migration;
only files numbered above it are linted.

## Invariants and gotchas

- Run it before you push a migration. The safe forms and the `-- safety-ok: <reason>` opt-out are in
  [migrations.md](../../docs/contributing/migrations.md) and the package README.
- It reads files only; it never connects to a database.
