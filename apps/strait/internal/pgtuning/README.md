# pgtuning

Pgtuning owns the table of PostgreSQL server settings Strait recommends, each with the value, the
rule that compares a server's value with it, and the measured reason. The compose stacks, the test
containers, the deployment guide, and the startup check all read from it, so a number is written
once. `cmd/strait` calls `Log` at start; `internal/testutil` and the compose contract test hold
their settings to it.

## Interface

- `Recommended() []Setting`: the table, in the order the guide lists it. Each call returns a new
  slice.
- `Setting.Matches(value, unit)`: whether a server's `pg_settings` value satisfies the setting.
  Memory compares in bytes and time in milliseconds, so `900` with unit `s` matches `15min`.
- `Check([]Observed) []Deviation` and `Names()`: the pure half of the check.
- `Log(ctx, Reader, *slog.Logger)`: reads the named settings through the `Reader`, logs one line
  for each difference and one summary line. A `Warn` setting costs durability or throughput; an
  `Info` setting depends on the hardware or on what else reads the database. It never returns an
  error and never stops the start.

## Hides

How a value is parsed and compared, and how the settings are read.

## Seams

- `Reader`: `store.Queries.PostgresSettings` in the server, a stub in the unit tests. Real.

## Edges

Imports no Strait package and no database driver. Imported by `cmd/strait`.

## Data

None. `store.PostgresSettings` reads `pg_settings`.

## How it works

1. At start `cmd/strait` hands `Log` a reader over the background pool.
2. The reader returns the name, setting, unit, and printed value of each recommended setting.
3. Each is compared by its rule: `Equal` (or one of `Also`), `AtLeast`, or `AtMost`.
4. Each difference is logged with the recommended value and the reason.

## Invariants and gotchas

- The values come from `BenchmarkTriggerToComplete` in `internal/queue`, run with
  `STRAIT_TEST_POSTGRES_ARGS` changing one setting at a time. Change a value only with a new
  measurement, and update `apps/docs/guides/deployment.mdx` with it.
- `docker-compose.base.yml` and `internal/testutil` must satisfy the table. A test in `cmd/strait`
  checks the compose file, and `PGTUNE-050` checks the test database: its only `Warn` difference
  is `fsync`, which tests turn off.
- A setting the server does not have is not a difference, so an older release does not log noise.
- Only heartbeats commit asynchronously; see `docs/architecture/run-lifecycle.md`. Never add
  `synchronous_commit` off to run state, the outbox, or the audit log.

## Testing

Unit tests cover the comparison (`PGTUNE-020` to `PGTUNE-042`); an integration test reads a real
server (`PGTUNE-050`, `PGTUNE-051`). The crash test for asynchronous heartbeats is in
`internal/store` (`PGTUNE-010` to `PGTUNE-013`). Scenario ID prefix: `PGTUNE`.

## Changing it

A new setting needs a measurement, a row in the guide and `SELFHOST.md`, and the flag in
`docker-compose.base.yml`. A new module import needs `internal/depguardcheck`.
