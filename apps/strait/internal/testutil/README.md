# testutil

The shared test fixtures: real Postgres, Redis and ClickHouse in containers, migrated and cloned per
test, plus builders for jobs, runs and pipelines, assertion helpers, and test credentials. Every
integration, end-to-end and crash test uses it; no product code imports it. Most of it builds only with
`-tags integration` or `-tags crash`, so a plain `go test ./...` compiles the small untagged part
(`ids.go`, `cmp.go`, `roundtrips.go`, the subpackages) and nothing starts a container.

## Interface

- `SetupTestDB`, `SetupSharedTestDB`, `SetupFreshTestDB`, `SetupTestRedis`, `SetupSharedTestRedis`,
  `SetupTestEnv`, `SetupTestClickHouse`: an isolated migrated database. By default they reuse one
  Postgres and one Redis container per test binary and clone a migrated template;
  `STRAIT_TEST_PERSIST_CONTAINERS=1` shares those two containers between the packages of a run and
  keeps them afterwards (CI's integration job), and `STRAIT_TEST_FRESH_CONTAINER=1` starts one
  container per call. Postgres isolation is a database per setup; Redis isolation is a database index
  per setup.
- `(*TestDB).CleanTables`: empties the tables a test wrote to.
- `PostgresImage`, `PostgresCommand()`: the server release and settings test databases run on
  (production settings, except `fsync` is off). `STRAIT_TEST_POSTGRES_ARGS` changes the settings.
  `STRAIT_TEST_CONTAINER_SCOPE` isolates containers between test binaries.
- `StartPooler`, `(*TestDB).AppPoolerURL`: a PgBouncer in transaction mode, of a test's own or shared in
  front of the shared server. `PoolerProtocol` reads `STRAIT_TEST_POOLER`, which sends the tests that
  connect as the application role through it.
- Builders: `BuildJob`, `MustCreateJob`, `BuildRun`, `MustCreateRun`, `MustEnqueueRun`,
  `MustAwaitChild`, `BuildPipeline...`, `MustCreatePipeline...`, `MustCreateEvent`, `Ptr`, and `ID(label)`
  for a deterministic id.
- Assertions: `AssertRunStatus`, `AssertRunCompleted`, `AssertRunFailed`, `WaitForStatus`,
  `AssertEventExists`, `AssertHTTPStatus`, `AssertEqual`, `AssertJSONEqual`, `JSONEqual`,
  `EquateEmpty`, `IgnoreFields`.
- Tenancy: `AccessProjectScope`, `SeedTenantRows`, `TripUnscopedAccess` and `UnscopedAccessCount` (make
  a statement that reaches a tenant table without a scope raise instead of returning nothing).
- `MigrationNamed`, `MigrationSQL`: find an embedded migration by its name, so a test of one holds when its number
  changes.
- `GenerateTest*`: secrets, keys, run and SSE tokens for tests.
- Subpackages: [`stack`](stack/README.md) (the real `strait` binary on the shared containers, for the crash harness
  and the end-to-end journeys), `tasks` (the goroutines of a test: `New`, `Limit`, `Go`, `Wait`), `leakcheck` (goroutine leak options for `TestMain`), `netfault` (a TCP proxy that cuts
  and restores a connection, and cuts it once before a request is read or after it is answered), `telemetrytest` (records spans, metrics and logs in memory), `pgxslow` (a pgx tracer that adds latency to matching queries).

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

1. The first setup on a container migrates a template database under an advisory lock, then seals it
   (no connections, marked as a template). Later setups, in this process or another, only clone it. A
   template that was left unsealed by a killed build is dropped and migrated again.
2. Each test clones the template, so tests run in parallel with isolated data.
3. `CleanTables` truncates only the listed tables that have pages on disk. Truncating all of them cost
   about 100 ms a call, which was most of the run time of the `store` suite.
4. `TestMain` of each package calls `leakcheck.Options()` so a leaked goroutine fails the run.

## Invariants and gotchas

- A test that depends on row level security must run as the application role, not the owner; the
  owner bypasses RLS. Use the tripwire to turn an unscoped statement into an error.
- Without persistence, containers are per test binary because the reaper removes a container soon
  after the process that made it exits; a binary that had picked it up by name would fail with
  "connection refused".
- Redis pub/sub channels are not scoped by database index. Two tests on one container that use the
  same channel name see each other's messages, so build channel names from unique ids.
- A test that crashes the server, needs another release or counts server connections starts its own
  container with `SetupFresh*`.
- Never point a test at a database you did not create. `SetupFresh*` drops what it made.
- Test credentials are fixed strings of valid shape; none is a real secret.

## Testing

`testutil` has its own tests for container naming and reuse, the cleanup table list and the round trip
counter. The suite layers are described in [testing.md](../../docs/testing.md).

## Changing it

A new table must be added to the clean list and to `SeedTenantRows`, or a test of row level security
passes without scanning it. A new fixture goes in the package that owns the behavior when only one
package uses it.
