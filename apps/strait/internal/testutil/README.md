# testutil

The shared test fixtures: real Postgres, Redis and ClickHouse in containers, migrated and cloned per
test, plus builders for jobs, runs and workflows, assertion helpers, and test credentials. Every
integration, end-to-end and crash test uses it; no product code imports it. Most of it builds only with
`-tags integration` or `-tags crash`, so a plain `go test ./...` compiles the small untagged part
(`ids.go`, `cmp.go`, `roundtrips.go`, the subpackages) and nothing starts a container.

## Interface

- `SetupTestDB`, `SetupSharedTestDB`, `SetupFreshTestDB`, `SetupTestRedis`, `SetupSharedTestRedis`,
  `SetupTestEnv`, `SetupTestClickHouse`: an isolated migrated database. By default they reuse one
  container per test binary and clone a migrated template; `STRAIT_TEST_FRESH_CONTAINER=1` starts one
  container per call.
- `PostgresImage()`, `PostgresCommand()`: the server release and settings test databases run on
  (production settings, except `fsync` is off). `STRAIT_TEST_POSTGRES_IMAGE` and
  `STRAIT_TEST_POSTGRES_ARGS` change them. `STRAIT_TEST_CONTAINER_SCOPE` isolates containers between
  test binaries.
- Builders: `BuildJob`, `MustCreateJob`, `BuildRun`, `MustCreateRun`, `MustEnqueueRun`,
  `MustAwaitChild`, `BuildWorkflow...`, `MustCreateWorkflow...`, `MustCreateEvent`, `Ptr`, and `ID(label)`
  for a deterministic id.
- Assertions: `AssertRunStatus`, `AssertRunCompleted`, `AssertRunFailed`, `WaitForStatus`,
  `AssertEventExists`, `AssertHTTPStatus`, `AssertEqual`, `AssertJSONEqual`, `JSONEqual`,
  `EquateEmpty`, `IgnoreFields`.
- Tenancy: `AccessProjectScope`, `SeedTenantRows`, `TripUnscopedAccess` and `UnscopedAccessCount` (make
  a statement that reaches a tenant table without a scope raise instead of returning nothing).
- `GenerateTest*`: secrets, keys, run and SSE tokens for tests.
- Subpackages: `leakcheck` (goroutine leak options for `TestMain`), `netfault` (a TCP proxy that cuts
  and restores a connection), `pgxslow` (a pgx tracer that adds latency to matching queries).

## Hides

Container naming and reuse, template database cloning, and wait-for-ready loops.

## Seams

The containers are the seam to the real services; the code under test sees only a pool or URL.

## Edges

Imports `domain`, `store`, `queue` and `wake`. Imported by test files, the `crash` and `loadtest` harnesses
and `depguardcheck`'s model.

## Data

Creates and drops databases of its own; it applies `apps/strait/migrations` to each template.

## How it works

1. The first call in a test binary starts the container and builds a migrated template database.
2. Each test clones the template, so tests run in parallel with isolated data.
3. `TestMain` of each package calls `leakcheck.Options()` so a leaked goroutine fails the run.

## Invariants and gotchas

- A test that depends on row level security must run as the application role, not the owner; the
  owner bypasses RLS. Use the tripwire to turn an unscoped statement into an error.
- Containers are per test binary because the shared container is removed by the process that made it;
  a shared scope across binaries makes a later test fail with "connection refused".
- Never point a test at a database you did not create. `SetupFresh*` drops what it made.
- Test credentials are fixed strings of valid shape; none is a real secret.

## Testing

`testutil` has its own tests for container naming and reuse, the cleanup table list and the round trip
counter. The suite layers are described in [testing.md](../../docs/testing.md).

## Changing it

A new table must be added to the clean list and to `SeedTenantRows`, or a test of row level security
passes without scanning it. A new fixture goes in the package that owns the behavior when only one
package uses it.
