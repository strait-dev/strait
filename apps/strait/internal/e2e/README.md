# e2e

End-to-end tests of the whole server over a real database and queue. Each test starts the API as an
`httptest` server, a real executor and a real PgQue queue against Postgres and Redis containers from
`internal/testutil`, and drives them through HTTP, so a route, a middleware, the store, the queue and
the worker all run together. The package has no product code: every file is a test and builds only with
`-tags integration`.

## Interface

None. Run it with `cd apps/strait && go test -tags integration ./internal/e2e/...`. CI runs it in the integration
jobs of `test.yml`; `e2e.yml` is the dashboard's browser suite, not this package. `TestMain` in `e2e_test.go` builds the shared environment; the test files group scenarios:
orchestration and pipelines, event triggers, job groups, race conditions, crash recovery in process,
resource exhaustion, SDK tokens, webhook secrets, pipeline dead letters, and load-shaped tests.

The subpackage [journey](journey/README.md) runs one customer flow per test against the real `strait` binary in
`all` mode, as the crash harness does: `go test -tags integration ./internal/e2e/journey/...`.

## Hides

How the environment is wired (store, queue, server, keys and projects), which matches `cmd/strait` closely
but not exactly.

## Seams

Real Postgres and Redis. The customer endpoint is an `httptest` server the test controls.

## Edges

Imports `rest`, `config`, `crypto`, `domain`, `projects`, `queue`, `store`, `testutil` and `usage`. Nothing
imports it.

## Data

Creates a migrated database through `testutil.SetupSharedTestEnv` with the namespace `e2e`.

## How it works

1. `TestMain` starts the containers, migrates, builds the store with context routing, the queue, the
   executor and the API server.
2. A test creates a project and API key, then calls the HTTP API and asserts on responses and rows.
3. A test that needs a customer endpoint starts one and counts what reaches it.

## Invariants and gotchas

- The tests share one environment per package run, so each test uses its own project and does not
  assume an empty database.
- This is not the crash harness: nothing here kills a process. Process-level recovery belongs in
  `internal/crash`; `crash_recovery_test.go` covers in-process failure only.
- Keep these tests about behavior across modules. A rule owned by one module is tested in that module.

## Testing

The package is the test. Scenario prefixes follow the owning module (`RUNS`, `PIPE`, `EVT`, `TRIG`). See
[testing.md](../../docs/testing.md#integration-tests) for the layers and how to hunt a flake.

## Changing it

A new end-to-end scenario goes in the file of its area. When `cmd/strait` changes how it wires the
server, update `TestMain` to match, or the tests stop describing the product.
