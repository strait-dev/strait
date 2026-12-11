# Strait Go Service

The core backend for Strait. This service handles the REST API, job dispatch, workflow orchestration, the gRPC worker plane, and monitoring. If you are contributing to the Go backend, this is where you work.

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

See `internal/config/config.go` for every supported env var and its default value.

## Source Of Truth

| Area | Source |
|---|---|
| Runtime wiring | `cmd/strait/services.go` |
| HTTP routes and OpenAPI registration | `internal/api/routes.go`, `internal/api/huma_registry.go`, `internal/api/huma_operations.go` |
| Configuration | `internal/config/config.go` |
| Domain states and event names | `internal/domain/types.go` |
| Database schema changes | `migrations/` |
| Customer-facing docs | `../docs/` |

---

## Configuration

All configuration is via environment variables. `internal/config/config.go` is the single source of truth. Every supported variable, its default, and its inline documentation live there. For a customer-facing reference, see `../docs/configuration/environment-variables.mdx`; for local examples, see the root `.env.example`.

---

## Database and migrations

Migrations live in `migrations/` as numbered `.up.sql` / `.down.sql` pairs, embedded in the binary via `//go:embed`. Migrations run automatically on startup. Files `000001` to `000010` are the baseline, one per schema area; `migrations/v1/` holds the frozen v1 history, which is not embedded. See [docs/contributing/migrations.md](docs/contributing/migrations.md).

**Rules:**

1. Create the next numbered pair: `000NNN_your_change.{up,down}.sql`
2. Write idempotent SQL. Use `IF NOT EXISTS` and `IF EXISTS`.
3. Always write the down migration and verify it cleanly reverts the up.
4. Never modify an existing migration. Always add a new one.

---

## Testing

```bash
go test ./...                       # unit tests
go test -race ./...                 # race detector. Run before every PR.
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
`LOADTEST_TIER=quick` (default) is the short tier that
`.github/workflows/p0-baseline.yml` runs on a push to any branch that touches the
engine paths; the same workflow runs `LOADTEST_TIER=full`, the recorded baseline,
nightly at 03:17 UTC and on manual dispatch (it has no pull request trigger):

```bash
LOADTEST_TIER=full STRAIT_TEST_FRESH_CONTAINER=1 \
  go test -tags loadtest,integration -count=1 -v -run '^TestP0' -timeout 90m ./test/loadtest/
```

`LOADTEST_RESULTS_DIR` writes one JSON file per scenario, and
`LOADTEST_SERVER_<NAME>` passes `<NAME>` to the server (for example
`LOADTEST_SERVER_WORKER_CONCURRENCY=50`).

---

## Monitoring

- **Metrics:** Prometheus, scraped at `/metrics`
- **Traces:** OTLP export to the OpenTelemetry Collector, forwarded to Grafana Tempo
- **Logs:** Structured JSON via `slog` (colorized in dev via `tint`). Level controlled by `LOG_LEVEL`.
- **Errors:** Sentry for unexpected errors needing human attention. Not for validation or expected 4xx.

---

## Contributing

### Code conventions

- Raw SQL with `pgx/v5`. No ORM, no query builders.
- Structured concurrency with `sourcegraph/conc` (safe goroutine lifecycle) and `alitto/pond` (bounded worker pools).
- Wrap errors with `%w` and enough context to trace the call site.
- No global state. Wire dependencies through constructors and functional options (`With*`).
- No emojis in code, comments, logs, or commit messages.

### Commit style

Conventional commits are required: `type(scope): summary`

```text
feat(api): add webhook retry endpoint
fix(worker): drain in-flight runs on SIGTERM
test(build): cover orchestrator dispatch paths
refactor(store): extract run query helpers
```

Never use `--no-verify`. If a lefthook check fails, fix the underlying issue.

## Docs Impact

When changing routes, environment variables, run states, webhook events, pricing gates, or user-visible behavior, update the docs in the same commit and run:

```bash
cd ../docs && bun run lint
```
