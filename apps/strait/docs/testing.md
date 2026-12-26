# Testing

How to pick a test layer, how to name a test that proves a scenario, and how the crash
harness and the load tests run locally and in CI. The commands every change runs are in section 7 of `AGENTS.md`; the crash
harness API is in [internal/crash/README.md](../internal/crash/README.md).

## Pick a layer

Pick the lowest layer that can show the failure. Each layer up costs more time and more
moving parts, and the higher layers run less often in CI.

| Layer | Proves | Build tag and command (from `apps/strait`) | CI |
|---|---|---|---|
| unit | logic with no Postgres or Redis | none: `go test ./...` | changed packages on every pull request, all of them under the race detector with `ci:test` |
| fuzz | parsers and validators under hostile input | none: `Fuzz*` targets | seeds with unit; up to 30 s each with `ci:full` |
| integration | SQL, locks, the queue, pub/sub on real Postgres 19 and Redis 8 | `integration`: `go test -tags integration ./...` | `ci:integration`; under the race detector instead with `ci:full` |
| crash | no run lost, stuck, or repeated when a process dies | `crash`: `go test -tags crash ./internal/crash/...` | `ci:crash`, see below |
| e2e | a flow across the API server, queue, and worker in one process | `integration`: `./internal/e2e/...` | with integration |
| journey | one user flow against the real `strait` binary in `all` mode, over its REST API | `integration`: `go test -tags integration ./internal/e2e/journey/...` | with integration |
| load | throughput, latency, timer wake, and soak limits | `loadtest`, see [Load tests](#load-tests) | `ci:load`; Chaos by hand |
| bench | the cost of one hot function | none: `go test -bench . -run '^$'` | Benchmarks, manual |

How to choose between neighbors:

- **Unit or integration.** A store or queue behavior that depends on SQL (row locks,
  `SKIP LOCKED`, constraints, triggers, transaction order) needs integration. A mock of
  `store` proves the call happened, not that the SQL does what the test claims.
- **Integration or crash.** An integration test can cancel a context or close a pool, but
  the process keeps its memory, its goroutines, and its deferred calls. Only a SIGKILL loses
  all three at once, so any claim of the form "if the process dies between write A and write
  B, the run still finishes" is a crash test.
- **e2e or integration.** `internal/e2e` wires the API server, queue, and worker in one test
  process on the integration containers. Use it when a scenario spans an HTTP request and
  the run it creates; a single module's behavior belongs in that module's package.
- **e2e or journey.** A journey (`internal/e2e/journey`) runs the built binary as a customer
  would meet it, on the stack of [internal/testutil/stack](../internal/testutil/stack/README.md)
  that the crash harness also uses. Use it for a flow a customer follows from end to end, named by
  its `E2E-` row. Time that the database clock keeps (cron fires, delays, TTLs, the webhook retry
  delay) and the webhook breaker's minute do not move with the stack's clock overlay, so a journey
  that needs them waits for them, kept short where the product allows.
- **Fuzz.** A `Fuzz*` target's seed corpus (`f.Add` and `testdata/fuzz`) runs as part of
  `go test ./...`. On the `ci:full` label and the release pull request CI also searches for new
  inputs, for up to 30 s a target, and a job that fails uploads what it found as the artifact
  `<shard>-failing-inputs`. To search by hand, run one target at a time:
  `go test -fuzz=FuzzName -run='^$' ./internal/<module>`. Commit a failing input under
  `testdata/fuzz` so the seed run keeps it.

## Integration tests

A file with `//go:build integration` runs only with the tag; a file without it runs in the
unit pass and must not need Docker. `internal/testutil` shares one Postgres and one Redis
container across tests and hands each caller its own database cloned from a migrated
template, so tests stay isolated without paying for a container or migrations each time.

Tenant-facing store and API tests run as the application role, `strait_app`, with row level
security forced, so a policy, a grant or a missing project binding fails them:

- In `internal/store`, `mustStore(t)` is the application role. A context that names a project
  runs under that project's policies; a context that names no scope runs as platform work, the one
  place the tests are more permissive than the binary, which refuses unscoped statements. The owner
  role is `superuserStore(t)` and `testDB.Pool`: use it for fixtures, for DDL, for a table the
  application role has no grant on, and for a check that must see every project.
- In `internal/rest`, `appRoleScopedPool(t, db)` is the pool for `store.NewWithContextRouting` and
  `ServerDeps.TxPool`, so each request runs under the project its middleware names. Seeds and
  counts that go through `db.Pool` stay on the owner role.
- Tests that stay on the owner role on purpose: the pool-size and connection-time load tests (they
  measure the pool, not the policies), the audit and probe tests that inject connection faults, the
  idempotency transaction fault test, and the queue, which is wired on `db.Pool`.

Environment the helpers read:

| Variable | Effect |
|---|---|
| `STRAIT_TEST_PERSIST_CONTAINERS=1` | keep the shared containers between runs: Ryuk is off and a container is reused by its fixed name. Without it each `go test` run names its containers after its own session, so a run never reuses a container Ryuk is about to remove |
| `STRAIT_TEST_FRESH_CONTAINER=1` | one container per setup call, the slow path |
| `STRAIT_TEST_DB_MAX_CONNS` | pool size per test database; CI uses 4 |
| `STRAIT_TEST_TIMING=1` | log how long each setup step took |
| `STRAIT_TEST_POOLER` | `prepared` or `unprepared`: the `internal/rest` tests that connect as the application role go through a transaction-mode PgBouncer, with prepared statements it tracks or with none. `scripts/pooler-tests.sh` runs both |

Gotchas:

- CI runs integration in shards (`.github/workflows/test.yml`) with `-p 2`: two packages test at
  once against the same Postgres and Redis containers, each with its own databases. A test that
  passes alone and fails there usually shares a project, job slug, or Redis key with another test,
  or reaches past its own database (`FLUSHALL`, an unfiltered `pg_stat_activity`): give each test
  its own names and stay inside its own databases.
- PostgreSQL 19 is the minimum and the only release the suites run on. Migrations refuse an
  older server.
- `go test -race ./internal/rest/` runs in one process in the default 8 GB Boat sandbox (about
  3 GB at its peak). It was killed there with `signal: killed` until the test helpers stopped
  holding every Server they built: close a Server with `closeOnCleanup(t, srv)`, which lets go of it
  after closing (the `testing` package keeps a finished test's cleanup functions until the binary
  exits), and key per-mock state in a `mockKeyed` table, not in a map keyed by the mock pointer.
  A test that allocates a response of tens of MiB per iteration should write a reused chunk to a
  discarding writer, as `TestCaptureWriterPropertyBoundedBuffer` does.
- Persisted containers are named `strait-test-*`. After a crashed run,
  `docker ps -aq --filter 'name=strait-test-' | xargs -r docker rm -f` clears them.

### Hunting flakes

A test that fails one run in twenty costs more than one that always fails, because nobody can
tell whether a red run is theirs. `scripts/flake-hunt.sh` reruns packages and counts how often each
test failed:

```bash
cd apps/strait
scripts/flake-hunt.sh -n 5 -p 4 ./internal/store/ ./internal/workers/   # five fresh runs, four packages at once
scripts/flake-hunt.sh -n 1 -c 5 -p 2 ./...                              # five passes inside one process
scripts/flake-hunt.sh -t crash -n 3 -r 'TestKillMid' ./internal/crash/  # crash tests
```

`-n` is the number of runs, and each is a new `go test` process with its own containers, so it
finds failures of the container lifecycle. `-c` is `go test -count`: it reruns the tests in one
process, so it finds tests that leave state behind for the next pass. `-p` is `go test -p`. The
output is one line per failing test with the number of runs it failed in; the log of every
failing run is kept under `.cache/flake-hunt/`. The exit status is 1 when any run failed.

What a flake has turned out to be here, in order of how often:

- A test that leaves work running. The next test cleans the database while the writer is still
  at it. `TestDB.CleanTables` waits for the other sessions of the database to finish, and runs
  a truncate that still loses a deadlock again. Stop what a test starts before it returns.
- A name two tests share: a project, a job slug, a Redis key. Give each test its own.
- A cleanup that names a large value. A finished test stays reachable from its parent, and the
  cleanup it ran stays in the slice that held it, so `t.Cleanup(srv.Close)` kept every closed
  `api.Server` alive for the whole package. Use `closeOnCleanup` in `internal/rest`, or close over
  nothing that is large.
- A table `CleanTables` does not empty. A test that counts rows passes alone and fails when it is
  repeated in one process. Every table is in `cleanedTables` (`internal/testutil/testdb.go`) or
  reached from one by a foreign key, unless a migration seeds it, and
  `TestCleanTablesCoversEveryTable` fails when a new table is neither: add it to the list.
- A queue consumer that outlives its test. `CleanTables` truncates the PgQue event tables, so it
  also moves every consumer to the newest tick of its queue with no batch open. A consumer named
  after its test would otherwise wait for a batch whose events are gone.
- A container that is not ready when the first connection arrives. Wait for a ping on the
  connection string a test will use, not only for the port (`testutil.WaitForPostgres`).

Never wrap an assertion in a retry. A retry belongs around starting a container or cleaning a
database, which assert nothing and are safe to run twice.

## Scenario IDs in test names

Each behavior Strait must handle has a scenario ID: a module prefix and a number, such as
`DUR-001`. A test that proves a scenario carries its ID in its name, in one of two forms:

```go
func TestRUNS014_RetriesRetryableFailure(t *testing.T) { /* ... */ }

t.Run("DUR-001 hard kills at random points lose no run", func(t *testing.T) { /* ... */ })
```

The ID is how a reader goes from a scenario to its proof: `grep -rn "DUR-001" apps/strait`
finds the test, and the coverage record points at that `file:line`. Run one scenario with
`-run`; Go turns spaces in subtest names into underscores, so
`-run 'TestP0BarJobKills/DUR-001'` matches the subtest above.

Rules:

- One scenario per test or subtest, so a failure names the scenario that broke.
- The test lives in the package that owns the behavior, not in a shared test package.
- A known gap a test observes but does not fail on is logged with its ID
  (`t.Logf("DUR-079 finding: ...")`), so the log search finds it next to the proofs.

`cmd/coveragecheck` (see [internal/coveragecheck/README.md](../internal/coveragecheck/README.md))
checks the plan's coverage matrices against the tests: a covered row must cite a test that
carries its ID, and a test that names an ID with no row fails. Run it as
`go run ./cmd/coveragecheck -coverage ../../docs/coverage -src .`.

## Crash tests

The crash harness starts the real `strait` binary as separate processes (the stack lives in
[internal/testutil/stack](../internal/testutil/stack/README.md)), kills them with
SIGKILL at kill points and at random times, restarts them, and checks the result from the
database. Read [internal/crash/README.md](../internal/crash/README.md) for its API, and
[internal/crashpoint/README.md](../internal/crashpoint/README.md) to add a kill point.

Write a crash test when the claim is about a process dying: a claimed run whose worker dies,
a completion write that never commits, a retry scheduled by a process that is gone. The
shape is always the same: `Start` a stack, create a job, start a load, kill (`RunKills` or
`KillAll`), stop the load, `WaitFinished`, and assert on the `Report` in subtests named by
scenario ID. `TestP0BarJobKills` in `p0_bar_test.go` is the reference. A kill point that a test
must reach is armed at 1 (`SetEnv(crashpoint.EnvVar, name)`) and driven until the process exits,
not left to a probability: `sweepKillPoints` does this for the run path.

### Running crash tests

From `apps/strait`:

```bash
go test -tags crash ./internal/crash/...
go test -tags crash -run 'TestP0BarJobKills/DUR-001' ./internal/crash/
STRAIT_CRASH_KILLS=1000 STRAIT_CRASH_STRICT=1 go test -tags crash -run TestP0BarJobKills -timeout 110m ./internal/crash/
```

| Variable | Effect |
|---|---|
| `STRAIT_CRASH_KILLS` | How many kills `RunKills` runs; a test reads it with `KillsFromEnv` and falls back to 100. CI uses 200 and the `Crash` pipeline by hand defaults to 1,000, but for the [shards with their own count](#in-ci). Tests with a fixed number of kills (such as `TestAllEngineProcessesKilled`) ignore it. |
| `STRAIT_CRASH_SEED` | Seeds the gaps and victims of `RunScheduledKills`, so a failing run repeats. A test logs the seed it used. |
| `STRAIT_CRASH_LOG_DIR` | Writes every line each process logs to `<dir>/<process>.log`, across restarts. The harness keeps only the last 200 lines, so a stall in the middle of a long run needs this. |
| `STRAIT_CRASH_STRICT=1` | Known failures run and fail instead of skipping (see below). |
| `STRAIT_CRASH_LEASE=production` | Starts every process with the shipped lease: `STALE_THRESHOLD` 20 s, `HEARTBEAT_INTERVAL` 5 s and `REAPER_INTERVAL` 30 s. Unset, the processes use a 4 s lease and a 1 s reaper, so a takeover takes seconds. |
| `STRAIT_CRASH_BINARY=/path/to/strait` | Skips the build when iterating on a test. The binary must be built with `-tags crash`, or kill points never fire and the "no kill point fired" check fails. |

**Known failures.** A bar the engine misses because of a filed bug is listed in `knownMisses`
or guarded by `knownMiss(t, "<issue>")` (`internal/crash/known_failures_test.go`). Outside
`STRAIT_CRASH_STRICT=1` the miss is logged and the rest of the test still runs, so an unrelated
change is not red on a pull request; the release pull request and the `Crash` pipeline by hand are
strict, so a release stays red until the bug is fixed. The pull request that fixes the bug removes the
entry. Never fix an engine bug inside a test change.

### In CI

`.github/workflows/crash.yml` runs `internal/crash` in shards picked by test name (`-run` and
`-skip`). `.github/crash-shards.json` lists them with the seconds each took and the job that runs
it. A job runs two of its shards at once, longest first, each as its own `go test` with its own
containers ([`crash-job.sh`](../../../.github/scripts/crash-job.sh)); a run by hand runs them one at
a time. Every top-level crash test belongs to exactly one shard.
`apps/strait/scripts/crash-shards.sh check` fails when a test is in no shard or in two, or a shard
selects nothing, so a new test needs a line in the JSON file (move or split a shard when its job
plans more than 12 minutes). The first job also runs `go test -tags crash ./internal/crashpoint/... ./internal/approvals/...`,
the only place the kill points' own tests run.

| Run | Kills | Strict | Production-lease shard | Lanes | Job timeout |
|---|---|---|---|---|---|
| `ci:crash` label | 200 | no | no | 2 | 30 min |
| `ci:full` label | 200 | no | yes | 2 | 30 min |
| Release pull request | 200 | yes | yes | 2 | 30 min |
| The `Crash` pipeline by hand | 1,000 | yes | yes | 1 | 240 min |

A test that measures a bar shares the runner with another shard in CI. When one misses its bound
there, run it alone before calling it a regression.

A shard with `kills` in `crash-shards.json` runs that many in every run, whatever the run's kill
count: `outbox` 100, `delivery` 24, `log-drain` 8, `production-lease` 20 and `clickhouse-export` 20.

The `production-lease` shard runs `TestP0BarJobKills` and the job kill rows
(`TestJobKillMidCall`, `TestJobKillClaimHolder`, `TestJobWorkerKilled`, `TestJobGatewayKilled`)
with `STRAIT_CRASH_LEASE=production`, 20 kills, and its own 230 minute test timeout, because each
takeover waits up to a 20 s lease plus a 30 s reaper cycle. Every other crash run uses a 4 s lease
and a 1 s reaper, so it cannot show a takeover that only fails with the shipped timings.

## Phase exit checklist

No pull request or release runs these as a phase exit does. Start each one by hand from the Actions
tab on the commit that closes the phase (see [ci.md](contributing/ci.md#runs-by-hand)).

- `Crash`, with its defaults: 1,000 kills, strict, with the production-lease shard.
- `Chaos`: every scenario of the chaos stack. It runs only by hand.

## Load tests

Five places hold load tests, each with its own harness:

- `test/loadtest` `TestP0*` (`-tags "loadtest,integration"`): the engine baseline. The
  real `strait` binary runs in `all` mode against test containers and measures trigger to
  start (LOAD-009, DUR-008), the smoke load (LOAD-002), the throughput ceiling (LOAD-001),
  timer wake (LOAD-010), queue rates (LOAD-025), that one project's load does not hold up
  the others (LOAD-027), and that heartbeats stay HOT updates (LOAD-030). `LOADTEST_TIER=quick` (default) takes a few minutes; `LOADTEST_TIER=full` is the
  recorded baseline. LOAD-001 fails when the ceiling per vCPU falls below a floor
  (`LOADTEST_BASELINE_RUNS_PER_VCPU` overrides it). `LOADTEST_QUEUE_RUNS` sets how many runs
  LOAD-025 sends through the queue; raise it to compare two builds, since a short run varies by
  a fifth. `LOADTEST_NOISY_RAISED_RATE` sets the load of the noisy project when its enqueue
  limit is raised. Run it from `apps/strait`:

  ```bash
  LOADTEST_TIER=quick STRAIT_TEST_FRESH_CONTAINER=1 \
    go test -tags loadtest,integration -count=1 -v -run '^TestP0' -timeout 90m ./test/loadtest/
  ```

- `test/loadtest/sysbench` (no build tags): the whole-system benchmark. It is a command that
  runs the same scenarios against two prebuilt `strait` binaries, a baseline and a candidate,
  on one Postgres and one Redis, and compares them. It measures triggers accepted per second,
  runs completed per second, trigger to start and completion to next step latency, statements,
  commits and WAL bytes per run, server and Postgres CPU, connections, and the error and 429
  rates (LOAD-001, LOAD-009, LOAD-011, LOAD-013, LOAD-014, LOAD-033). Each scenario runs on a
  fresh database and a fresh server, and the binaries alternate order from one scenario and
  round to the next. The baseline binary is built from `master`, which needs the
  previous change data capture service to start; the harness serves a fake that reports a
  healthy consumer and returns no message. Run it from `apps/strait` with Docker running (about 40 minutes per round on
  4 vCPU):

  ```bash
  go build -o .strait/bench/strait-v2 ./cmd/strait
  # build the baseline the same way from a checkout of master
  go build -o .strait/bench/sysbench ./test/loadtest/sysbench
  .strait/bench/sysbench -bin master=.strait/bench/strait-master -bin v2=.strait/bench/strait-v2 \
    -rounds 2 -out .strait/bench/results
  .strait/bench/sysbench -report -out .strait/bench/results   # markdown tables and findings
  ```

  `test/loadtest/sysbench/compare.sh` does the build and the run in one step from git refs,
  for example `compare.sh -r 2 master=master v2-old=950e5aa80 v2-new=v2-local`. Its default
  scenarios are the 300 triggers per second case and the 10 project cases with
  `DB_MAX_CONNS=200`; `-s` picks others.

  `-list` names the scenarios, `-scenarios` picks some, and `-scale-duration`, `-scale-rate`
  and `-scale-size` shrink a run for a quick pass. A figure is the median of its rounds; the
  report flags every figure where a binary is more than 10% worse than the baseline, the binary
  labeled `master` or else the first label in alphabetical order. The
  recorded results are in [the system benchmark ledger](../test/loadtest/sysbench/ledger/README.md).

  `sysbench -capacity` is the capacity matrix: twelve areas (HTTP runs, gRPC workers, pipeline
  chains, fan-out and DAGs, schedules, event waits, job chaining, webhook deliveries, API reads,
  SSE streams, and multi-tenant limits), each driven as a step load on one server until a step
  breaks the objective, on every binary and a fresh database per cell. The objective is p99
  trigger to start under one second, no errors, shed under 1%, and every accepted unit finished.
  The last step that held is the maximum sustainable load; the first step is the common load at
  which latency and the database cost per unit are read. A cell whose endpoint circuit tripped
  is invalid. `test/loadtest/sysbench/capacity.sh` builds four refs, runs the matrix (about an
  hour a round on 4 vCPU and 8 GB; `-r` repeats it and the report gives the median, the range and
  a noisy mark) and writes [capacity.md](perf/capacity.md) and `perf/capacity.json`; `-areas` and
  `-configs` pick part of it, and `-capacity-report` renders the report again from the recorded
  cells.
- `test/loadtest` `TestGatewayLoad` (`-tags "loadtest,integration"`, run by hand with
  `LOADTEST_GATEWAY=1`): 500 workers on one gateway by default, 10,000 at the full size, with
  the credit check of WRK-162. Its settings and results are in
  [perf/gateway.md](perf/gateway.md).
- `test/loadtest` other tests (`-tags "loadtest,integration"`): Vegeta HTTP load per API
  area against an in-process server on the integration containers. The server is wired like
  the API path of `strait` (`server_test.go`): rate limits are off and database admission
  control is on, so a stress or spike load asserts the success of the admitted requests.
- `internal/loadtest` (`-tags loadtest`): ramps, ceilings, chaos, and endurance against a
  running server. Start it with `make loadtest-server`, then a `make loadtest-*` target; the
  chaos suite needs its own container stack (`make loadtest-chaos-stack-up`). See
  [internal/loadtest/README.md](../internal/loadtest/README.md).
- `internal/e2e` `TestLoad*` tests (`-tags integration`): volume tests of the queue, store,
  and pipelines, sized by `LOADTEST_VOLUME_TIER`.

In CI:

| Pipeline | Runs | Trigger |
|---|---|---|
| `loadtest.yml` | the Vegeta tests in four jobs of two lanes and, beside them in a job of their own, the capacity checks: the quick validation, the quick `TestP0*` tier, and the `internal/e2e` load tests when the integration suite does not run | `ci:load`, `ci:full`, the release pull request, a manual run of `CI` with the `load` or `full` suite, or of `Load Tests` |
| `p0-baseline.yml` | `TestP0*` alone | manual |
| `chaos.yml` | `make loadtest-chaos` against the chaos stack | manual |

The numbers describe the machine they ran on: compare a change against a run on the same
runner type, never against a number in a doc.

## Measurements that are not checks

`TestHeartbeatFlushCost` (`internal/queue`) reports what one heartbeat flush of N running runs
writes: WAL bytes and records, full page images, rows updated, and latency, then the WAL per second
and statements per second at a heartbeat interval of 5 s and of 10 s. It skips unless asked:

```bash
STRAIT_HEARTBEAT_COST=1000,10000 go test -tags integration -run TestHeartbeatFlushCost -v ./internal/queue/
```

## Benchmarks

`Benchmark*` functions sit next to the code they measure. Compare before and after with
`-count` of at least 5 and `benchstat`; one run is noise. The Benchmarks pipeline runs them
by hand only.

## Diagnosing a load run

A throughput or latency number says a run is slow, not why. `test/loadtest/diag` records, over
the same window, where Postgres sessions wait, which statements run and how many per run, and
the server's pprof profiles, so two binaries can be compared on the same load.

What a window records:

- **Wait events.** Every 50 ms it reads `pg_stat_activity` and counts the busy sessions by wait
  event (`Lock:transactionid`, `IO:DataFileRead`, `LWLock:*`, `Client:ClientRead`, or "CPU" for a
  session that is active and not waiting) with the statements that sat in each. A session that
  waits on a lock is listed with the last statement of the session that holds it, and a session
  idle in a transaction is listed by its last statement. A transaction that holds a pooled
  connection while it waits for something outside the database shows up there.
- **Statements per run.** The change of `pg_stat_statements` between the start and the end of
  the window, per query text and grouped by shape (`INSERT runs`, `UPDATE usage_daily`,
  `CALL pgque.receive`, `TX COMMIT`), as calls per run, milliseconds per run and mean time. The
  counters are not reset, so a harness that reads them itself is not disturbed.
- **Profiles.** A CPU profile (20 s by default, starting 5 s into the window) and the allocs,
  mutex, block and goroutine profiles at the end, written as `.pb.gz` files, with the top
  functions of each in the report when `go` is on the `PATH`.

Files for a window labelled `L`: `L.diag.txt` (read this), `L.diag.json` (what `compare`
reads), and `L.<profile>.pb.gz` (open with `go tool pprof`).

### Turning it on in a harness

The harness calls `diag.Start` when its measured window opens and `Session.Stop(ctx, runs)` when
it closes, then `Report.WriteFiles(dir, label)`. `diag.FromEnv` reads these variables, so a run
turns it on without a code change:

| Variable | Meaning |
|---|---|
| `LOADDIAG_DIR` | Turns the diagnostics on and names the output directory. |
| `LOADDIAG_SECRET` | Profiling secret, at least 16 characters. Default `loaddiag-profiling-secret`. |
| `LOADDIAG_SAMPLE` | Wait sampling interval. Default `50ms`. |
| `LOADDIAG_CPU_SECONDS` | CPU profile length, at most 30. Default 20. |
| `LOADDIAG_NO_PROFILES` | Any value skips the pprof capture. |
| `SYSBENCH_STATEMENT_TRACK` | `top` makes the sysbench stack count only the statements a client sends, so nested calls of RLS helpers and PgQue functions do not inflate the count. Default `all`. |

`Env.ServerSettings()` returns the server settings that serve the profiles
(`STRAIT_PROFILING_ENABLED=true` and `STRAIT_PROFILING_SECRET`); the harness merges them into the
environment of the server it starts. `Env.Start(ctx, dsn, statementsDSN, serverURL)` opens the
session.

### Attaching by hand

Against a database and server that already run:

```bash
cd apps/strait
go run ./test/loadtest/diag/cmd/loaddiag record \
  -dsn postgres://bench:bench@127.0.0.1:55432/bench_app \
  -statements-dsn postgres://bench:bench@127.0.0.1:55432/postgres \
  -pprof-url http://127.0.0.1:8080 -secret "$STRAIT_PROFILING_SECRET" \
  -duration 40s -runs 12000 -out ./diag -label v2-300
go run ./test/loadtest/diag/cmd/loaddiag compare ./diag/master-300.diag.json ./diag/v2-300.diag.json
```

`compare` lines two reports up by statement shape and by statement text, largest increase in
calls per run first, so a binary whose SQL differs in column lists or table names still lines up
with the other. Pass `-runs` (the runs the window created) or per-run figures stay at zero.

### What it needs and what it cannot say

- `pg_stat_statements` must be in `shared_preload_libraries` and created with
  `CREATE EXTENSION` in one database; pass that database as the statements DSN when it is not the
  one under load. Without it the report notes that the statement table is empty and still records
  waits and profiles.
- The role needs to read other sessions' queries (a superuser or `pg_read_all_stats`).
- The allocs, mutex, block and goroutine profiles are totals since the process started, so start
  a fresh server per window, or they include earlier load. The CPU
  profile covers only its own seconds.
- The profiling routes allow 30 requests a minute per client; a window uses five and retries a
  throttled answer. An overloaded server may not answer the CPU profile in time; the report then
  notes it.
- A wait reading is a sample at one instant every 50 ms. It ranks where sessions spent time; it
  does not time a lock. Use the share of readings, not the count, to compare two runs.
- Statement shapes are a best effort from the query text. The statement table is the source.
