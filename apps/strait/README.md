# Strait Go Service

The server of Strait, an open source durable execution engine: one Go binary with the REST API, the engine that
runs jobs, pipelines and workflows, and the gRPC gateway for workers. This file says how to build, test and
change it.

How the parts fit together, the modes, and the path of a request and a run are in
[ARCHITECTURE.md](../../ARCHITECTURE.md). Each package under `internal/` has its own
`README.md`; the [package list](docs/architecture/overview.md#packages) says which one to open.
Service wiring is in `cmd/strait/services.go`.

## Getting started

**Prerequisites:** Go (the version in `go.mod`), Docker (testcontainers + local infra),
`golangci-lint`. [Local setup](docs/contributing/local-setup.md) has the rest.

```bash
# Start the local stack (Postgres, Redis, Strait), from the repository root.
make dev

# Build.
cd apps/strait
go build ./...

# Run unit tests
go test ./...

# Run local integration shards with shared testcontainers
make test-integration-fast

# Lint
golangci-lint run --timeout=10m ./...
```

## Where things are

| Area | Source |
|---|---|
| Runtime wiring | `cmd/strait/services.go` |
| HTTP routes and OpenAPI registration | `internal/rest/operation.go`, `internal/rest/plane.go`, `internal/rest/routes_<area>.go` |
| Configuration | `internal/config/config.go` |
| Domain states and event names | `internal/domain/types.go` |
| Database schema changes | `migrations/` |
| Configuration reference for users | `../docs/configuration/environment-variables.mdx`, and the root `.env.example` |
| User docs | `../docs/` |

## Database and migrations

Migrations are numbered `.up.sql` and `.down.sql` pairs in `migrations/`, embedded in the binary and applied at
start. Files `000001` to `000011` are the baseline, one per schema area. Never edit an applied migration: add the
next pair, by the rules in [migrations.md](docs/contributing/migrations.md).

## Testing

```bash
go test ./...                       # unit tests
go test -race ./...                 # race detector, before every pull request
go test -tags=integration ./...     # integration tests (real Postgres via testcontainers)
```

`go test -tags=integration ./...` above runs every integration-tagged test in the
module. `make test-integration` runs the narrower, race-enabled variant that CI
relies on: `go test -race -tags=integration -timeout=20m ./internal/store ./internal/queue ./internal/pubsub ./internal/e2e`.

For repeated local integration runs, keep shared Postgres and Redis containers
alive across `go test` package processes during a controlled sharded run:

```bash
make test-integration-fast              # all local integration shards
make test-integration-clean             # remove strait-test-* containers
./scripts/test-integration-fast.sh smoke # one shard
./scripts/test-integration-fast.sh db api
```

The fast runner sets `STRAIT_TEST_PERSIST_CONTAINERS=1`, `GOMAXPROCS=2`, and
`go test -p 1`, then cleans the shared containers at exit. Persistent mode is
opt-in and continues to give each test an isolated Postgres database or Redis
logical DB. Use `--keep-containers` when intentionally iterating on a small
target and you want the next command to reuse already warm containers.

| File pattern | Purpose |
|---|---|
| `*_test.go` | Standard unit and integration tests |
| `*_adversarial_test.go` | Security and abuse-case tests: auth bypass, injection, oversized input |
| `*_fuzz_test.go` | Go fuzz tests for input parsing |

Mocks are generated via `moq`. Run `go generate ./...` after interface changes.

`internal/loadtest` is the throughput/concurrency/chaos/endurance harness for
measuring Strait's performance limits; see its own
[README](internal/loadtest/README.md). `test/loadtest` is a separate,
build-tagged suite of API/functional tests (`-tags loadtest,integration`) run
through the root Makefile's `make test-load`.

The `TestP0*` tests in `test/loadtest` are the engine's latency and throughput
baseline: they start the real binary in `all` mode against test containers and
measure trigger to start, timer wake, the throughput ceiling, and queue rates.
`LOADTEST_TIER=quick` (default) is the short tier that the `capacity` job of
`.github/workflows/loadtest.yml` runs for the `ci:load` label;
`.github/workflows/p0-baseline.yml`, run by hand, also takes
`LOADTEST_TIER=full`, the recorded baseline:

```bash
LOADTEST_TIER=full STRAIT_TEST_FRESH_CONTAINER=1 \
  go test -tags loadtest,integration -count=1 -v -run '^TestP0' -timeout 90m ./test/loadtest/
```

`LOADTEST_RESULTS_DIR` writes one JSON file per scenario, and
`LOADTEST_SERVER_<NAME>` passes `<NAME>` to the server (for example
`LOADTEST_SERVER_WORKER_CONCURRENCY=50`).

## Monitoring

- **Metrics:** Prometheus, scraped at `/metrics`
- **Traces:** OTLP export to the OpenTelemetry Collector, forwarded to Grafana Tempo
- **Logs:** Structured JSON via `slog` (colorized in dev via `tint`). Level controlled by `LOG_LEVEL`.
- **Errors:** Sentry for unexpected errors needing human attention. Not for validation or expected 4xx.

## Contributing

The rules for code, tests, commits and docs are in [AGENTS.md](../../AGENTS.md). A change to a route, an environment
variable, a run state, a webhook event or a limit updates `apps/docs` in the same commit; check it with
`cd ../docs && bun run lint`.
