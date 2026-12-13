# cmd/strait

The server binary: it reads configuration, opens the database pools and Redis, runs migrations, builds
the modules, starts the services the chosen mode needs, and drains them on shutdown. It holds wiring,
not product logic: a rule that belongs to a module lives in that module, and this package only connects
the modules to each other and to the process.

## Interface

- `strait serve [--mode api|worker|all]` (also `strait --mode ...` and `strait server start`): the
  default command. The mode comes from `--mode`, then `MODE`, default `all`. Any other value is refused.
- `strait migrate create <name>`, `up [n]`, `down <n>`, `status`: the embedded SQL migrations
  (`apps/strait/migrations`). The server also applies them at start unless `MIGRATION_MODE=manual`; run
  `migrate up` against the direct database port when the service connects through a transaction pooler.
- `strait health [--url] [--quiet]`: a readiness probe for container health checks
  (`/health/ready`). `strait version [--short]`.
- Other binaries in `cmd/`: [coveragecheck](../coveragecheck/README.md),
  [depguardcheck](../depguardcheck/README.md), [migrationlint](../migrationlint/README.md),
  [gen-audit-schema](../gen-audit-schema/README.md) and [dogfood-worker](../dogfood-worker/README.md).

## Hides

Process lifecycle, signal handling, and the order in which services start and stop.

## Seams

The wiring files are where every module seam gets its production adapter: `store.Queries` for the store
interfaces, `redis` for pub/sub and caches, `usage` for admission limits, and `projects` for sealed
secrets. They are the only non-test code outside `internal/store` that may use the database driver.

## Edges

May import any package, by the depguard rule. Nothing imports it.

## Data

Owns no table. `migrate` and the startup path apply the schema; `store.RunMigrations` does the work.

## How it works

1. `main.go` (`runServe`) loads and validates config, then starts telemetry, Sentry, metrics, the log
   bridge, ClickHouse (optional) and the profiler.
2. `pools.go` opens one connection pool per database path (API, dispatch, background, analytics, and one for
   leader locks) from `DB_MAX_CONNS`; a path the mode does not run shares the background pool, and a
   budget too small to split is one pool ([data and tenancy](../../docs/architecture/data-and-tenancy.md#connection-pools)).
3. Migrations run (or are checked in manual mode), the cache warmer runs, and startup safety checks
   refuse a database with missing queue triggers or a bad migration state.
4. `services.go` has one `start*` function per service, each returning early when the mode does not run
   it: `startAPIServer`, `startGRPCServer`, `startWorker` (executor, scheduler loops, retention, chain
   relay, timers), `startWorkerPlaneExecutor` (in `api` mode, the executor of the connected workers'
   runs), the outbox relay, webhook, notification and log drain workers, the cache bus, usage
   leases and sweeps, and the database and queue samplers.
5. On a signal the services stop in reverse order: the API drains requests, the executor drains in-flight
   runs up to the drain timeout, the exporter flushes, then pools close.

## Invariants and gotchas

- The binary refuses to start when Postgres or Redis is missing or unreachable, when the encryption key
  is unusable, or when the database holds a v1 migration table.
- Shutdown order is load-bearing: the exporter's `Stop` must run before pools close, and in-flight runs
  must finish or be handed back before the executor stops (`shutdown_wiring_test.go`,
  `api_shutdown_test.go`). Do not reorder defers without those tests.
- Keep startup free of business rules. A new setting is read from `config.Config`, never from the
  environment here.
- The self-host compose file is a contract: `compose_contract_test.go` fails when it ships development
  secrets or a database without TLS in production mode.

## Testing

Unit tests per wiring unit (`pools_test.go`, `usage_test.go`, `services_test.go`, `root_test.go`) and
integration tests for pools, job chaining, and a split `api` and `worker` deployment. `outbox_wiring_test.go` keeps the strong cache policies
tied to outbox invalidation. The crash harness (`internal/crash`) runs this binary built with
`-tags crash`.

## Changing it

A new service is a `start*` function that checks the mode, registers its shutdown, and has a wiring test.
A new subcommand updates this README and the CLI help. A new environment variable goes through
`internal/config`.
