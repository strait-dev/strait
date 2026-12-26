# cmd/strait

The server binary: it reads configuration, opens the database pools and Redis, runs migrations, builds
the modules, starts the services the chosen mode needs, and drains them on shutdown. It holds wiring,
not product logic: a rule that belongs to a module lives in that module, and this package only connects
the modules to each other and to the process.

## Interface

- `strait serve [--mode api|engine|gateway|all]` (also `strait --mode ...` and `strait server start`): the
  default command. The mode comes from `--mode`, then `MODE`, default `all`. Any other value is refused,
  and `worker` with a hint to use `engine`.
- The ops listener of an `engine` or a `gateway`, on `OPS_PORT`: `/livez`, `/readyz` and, behind the
  internal secret, `/metrics`. The `api` and `all` modes answer on the API port instead: `/health`,
  `/health/ready` and `/metrics`.
- `strait migrate create <name>`, `up [n]`, `down <n>`, `status`: the embedded SQL migrations
  (`apps/strait/migrations`). The server also applies them at start unless `MIGRATION_MODE=manual`. Both
  connect to `DATABASE_DIRECT_URL` when it is set, because migrations cannot go through a transaction pooler.
- `strait health [--mode] [--url] [--quiet]`: a readiness probe for container health checks. It asks the
  listener of the mode in its environment. `strait version [--short]`.
- `strait seed-dev`: a development organization, project and API key with every project permission, made by
  `projects.SeedDevelopment` in one transaction. It takes no flags and refuses, non-zero with the reason on stderr,
  unless `STRAIT_ENV=development` (checked before the configuration loads) and the database has no organization and
  no project. It reads `DATABASE_URL` and the rest of the configuration as `serve` does, logs to stderr, and prints
  one JSON object on stdout: `{"organization_id","project_id","api_key"}`, public ids and a `strait_` key. The CLI
  runs it as `docker exec <container> strait seed-dev`.
- Other binaries in `cmd/`: [ciplan](../ciplan/README.md), [coveragecheck](../coveragecheck/README.md),
  [depguardcheck](../depguardcheck/README.md), [migrationlint](../migrationlint/README.md),
  [gen-audit-schema](../gen-audit-schema/README.md), [dogfood-worker](../dogfood-worker/README.md),
  [protocompat](../protocompat/README.md) and [testtimings](../testtimings/README.md).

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
   bridge, ClickHouse (optional; `connectClickHouse` goes on when it is down, and reads and the export begin once it answers) and the profiler.
2. `pools.go` opens one connection pool per database path (API, trigger, dispatch, timer, background,
   analytics, and one for leader locks) from `DB_MAX_CONNS`; a path the mode does not run shares the background pool, and a
   budget too small to split is one pool ([data and tenancy](../../docs/architecture/data-and-tenancy.md#connection-pools)).
3. Migrations run (or are checked in manual mode), the cache warmer runs, and startup safety checks
   refuse a database with missing queue triggers or a bad migration state.
4. `modes.go` is one table of components, each with the modes that run it, in start order. `process.serve`
   starts those of the mode; `services.go`, `ticker.go`, `usage.go` and `ops_server.go` hold their `start*` functions.
   Each service is a named task of one `serviceGroup` (`service_group.go`).
5. `engine_workers.go` decides how a worker-mode run reaches a worker. An `engine` sends it through the
   database to the gateway that holds the worker's stream. An `all` process tries its own streams first. The
   file also holds the pass over late worker results. `gateway_workers.go` is the other side: it makes the gRPC
   server of a `gateway` take the tasks engines address to it. Only an engine claims runs, so a gateway has no
   executor.
6. On a signal readiness starts to refuse and every service of the mode drains, all at once. An `api` finishes
   its requests and an `engine` its runs, and neither holds a worker stream. A `gateway` takes no new stream, lets
   the calls of its workers finish and ends their streams
   ([the drain](../../internal/workers/README.md#the-drain)). An `all` process does all three.
   `WORKER_DRAIN_TIMEOUT` bounds the runs and the calls.
7. Once every service has returned, the listener and the wakes of a gateway's task delivery end, the exporter
   flushes, the ops listener closes, and then the pools close. Open streams need each of them until their end.
8. The process exits with code 0 after a signal, in every mode. A service that fails ends the others, and the
   process exits with another code, also when the failure comes during the stop. The error names every service that
   failed. A panic in a service is such a failure: it is logged at once with its stack, and the others drain.

## Invariants and gotchas

- The binary refuses to start when Postgres or Redis is missing or unreachable, when the encryption key
  is unusable, or when the database holds a v1 migration table.
- Shutdown order is load-bearing: the exporter's `Stop` must run before pools close, and in-flight runs
  must finish or be handed back before the executor stops (`shutdown_wiring_test.go`,
  `api_shutdown_test.go`, `modes_test.go`, `service_group_test.go`). Do not reorder defers without those tests.
- A service that returns the error of its canceled context did not fail (`runService`), unless nothing told the
  process to stop.
- Every service of a component starts, also after a signal or a failure during the start. tick refuses a task
  once its group is canceled, and a listener without the service that shuts it down would hang the stop, so
  `runServices` gives the services a context of their own. Start services with `serviceGroup.Go`.
- What the drain of a service still needs, such as the wakes of open streams, runs in a `loopGroup` and is stopped
  after the services. Its loops do not depend on each other.
- `/livez` answers during a drain, and stops only after every other service. An orchestrator that got no
  answer would kill the process with runs in flight.
- An `api` or `gateway` process runs no loop that has one owner, and `all` is the union of the split modes.
  `modes_test.go` spells out the components of each mode.
- A split deployment needs an `engine`: the ticker, the event relay and every delivery worker run only there.
  The ticker runs on one engine of them all, the holder of its lock (`ticker.go`).
- Keep startup free of business rules. A new setting is read from `config.Config`, never from the
  environment here.
- The self-host compose file is a contract: `compose_contract_test.go` fails when it ships development
  secrets or a database without TLS in production mode.

## Testing

Unit tests per wiring unit (`pools_test.go`, `usage_test.go`, `services_test.go`, `root_test.go`) and
integration tests for pools, job chaining, the ticker on three engines, a split `api`, `engine` and `gateway` deployment,
and `seed-dev` on an empty database, whose key then works against the API (`seed_dev_integration_test.go`).
`outbox_wiring_test.go` keeps the strong cache policies tied to outbox invalidation. The crash
harness (`internal/crash`) runs this binary built with `-tags crash`.

## Changing it

A new service is a `start*` function and a row of the table in `modes.go`, with its modes in
`modes_test.go`. It registers its shutdown and has a wiring test. A function never checks the mode itself.
A new subcommand updates this README and the CLI help. A new environment variable goes through
`internal/config`.
