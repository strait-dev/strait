# loadtest

The load and chaos harness. It drives a running Strait server through its HTTP API with ramps,
ceilings, multi-tenant simulation, endurance, and chaos scenarios, serves a local customer
endpoint that the jobs dispatch to, and judges each scenario from Postgres and the endpoint's
ledger. Only tests and `cmd/report` call it; no product code imports it. Everything except
`doc.go` builds only with `-tags loadtest`.

The P0 baseline tests that start the real binary in `all` mode themselves live in
`apps/strait/test/loadtest`, not here; see [testing.md](../../docs/testing.md#load-tests).

## Interface

Entry points are the `Test*` functions in `loadtest_test.go`, run through `make loadtest-*`
(targets in `apps/strait/Makefile`, from `apps/strait/`):

| Target | Test | Duration |
|---|---|---|
| `loadtest-server` | starts Strait configured for load testing | until stopped |
| `loadtest-quick` | `TestQuickValidation` (5 s steps) | up to 3 min |
| `loadtest-throughput` | `TestThroughputCeiling` | up to 2 h |
| `loadtest-concurrency` | `TestConcurrencyCeiling` | up to 1 h |
| `loadtest-endurance` | `TestEndurance` (24 h at 70% of the ceiling) | 24 h |
| `loadtest-errors` | `TestErrorScenarios` (every error scenario) | up to 1 h |
| `loadtest-chaos` | `TestChaosAll` | up to 4 h |
| `loadtest-all` | quick, throughput, concurrency | |
| `loadtest-report` | HTML and JSON report from `loadtest-results/` | |
| `loadtest-unit` | unit tests of the framework itself | under 1 min |
| `loadtest-flush` | delete queued and running load test runs from Postgres | |

Other tests run directly: `TestEnduranceWeekend` and `TestProductionValidation` (needs
`LOADTEST_STRAIT_URL` of a deployed instance). The tests of the LOAD rows check the row's expected
result. Each size is a setting whose default is a small run a 4 vCPU sandbox holds; the full size of
the row is next to it. Run them against a server started as below, with
`LOADTEST_UNSIGNED_DISPATCH=true` (see the gotchas):

| Row | Test | Check | Small default | Full size |
|---|---|---|---|---|
| LOAD-004 | `TestProductionSimulation` | Every tenant, a project of its own, gets its runs started; the slowest tenant's trigger to start p99 is at most `LOADTEST_FAIRNESS_RATIO` (3) times the median tenant's, taken of at least `LOADTEST_FAIRNESS_FLOOR` (100ms) | `LOADTEST_TENANTS=20`, `LOADTEST_DURATION=1m`, `LOADTEST_TENANT_RATE_SCALE=20` | 500 to 2,000 tenants, 4h, scale 1, `LOADTEST_TIME_OF_DAY=true` |
| LOAD-005 | `TestBreakingPoint` | Adds tenants until the error rate passes 0.1%; every refusal is 429 or 503; no accepted run is lost within `LOADTEST_SETTLE` (2m) | `LOADTEST_BREAK_TENANTS=10`, `LOADTEST_BREAK_STEP_TENANTS=10`, `LOADTEST_BREAK_STEP=30s`, `LOADTEST_BREAK_STEPS=3` | 100, 100, 30m, 0 (until it breaks) |
| LOAD-006 | `TestErrorScenarios` | Each of the 12 scenarios ends every run in its state: `completed` for a success, `dead_letter` for an error, a call that never answers, or a dropped connection | `LOADTEST_ERROR_RUNS=5` | 100 |
| LOAD-007 | `TestBackpressureCeiling` | Past the project's enqueue cap (`project_rate_limits`) triggers get 429 or 503 and nothing else; accepted runs stay within the cap, its refill and `LOADTEST_BACKPRESSURE_LEASE_SLACK` (64); the server heap grows at most `LOADTEST_BACKPRESSURE_HEAP_GROWTH_MB` (256) | `LOADTEST_BACKPRESSURE_CAP=200`, `LOADTEST_BACKPRESSURE_REFILL=20`, `LOADTEST_BACKPRESSURE_RATE=200`, `LOADTEST_BACKPRESSURE_DURATION=30s` | rate 2,000, 10m |

A server for them, on the stack of `make dev-up` or the chaos stack below, with its rate limits off:

```bash
STRAIT_ENV=development MODE=all DATABASE_URL=... REDIS_URL=... INTERNAL_SECRET=loadtest-secret-that-is-long-enough \
  JWT_SIGNING_KEY=... ENCRYPTION_KEY=... SECRET_ENCRYPTION_KEY=... ALLOW_PRIVATE_ENDPOINTS=true \
  RATE_LIMIT_REQUESTS=0 TRIGGER_RATE_LIMIT_REQUESTS=0 PORT=7676 strait
LOADTEST_UNSIGNED_DISPATCH=true go test -tags=loadtest -run 'TestProductionSimulation|TestBreakingPoint|TestErrorScenarios|TestBackpressureCeiling' -timeout 30m -v ./internal/loadtest/
```

Exported types a test builds on:

- `Harness` (`harness.go`): the database pool, Redis client, HTTP client, test server, and
  result writer. `Harness.Healthy`, `RunOutcomes`, `ReaperCycles`, and `WaitRunStreamEvent`
  (`chaos_outcome.go`) read the state a chaos verdict needs.
- `TestServer` (`server.go`): the customer endpoint, with seven job endpoints and a dispatch
  ledger keyed by `X-Run-ID`. `ErrorScenarioAnswer` says how `/error-scenario` answers each of
  the 12 error scenarios: success, a 500, no answer, or a dropped connection.
- `Harness.CreateProject` and `Harness.CreateTenantProjects` create projects through the API;
  `Setup` creates the project the standard jobs run in (`Harness.ProjectID`) unless
  `HarnessConfig.ProjectID` names one. `SettleRuns`, `StartLatencies`, `EvaluateFairness` and
  `ServerMetric` (`checks.go`) read what the row checks judge.
- `ChaosEngine` with `AllChaosScenarios` and `RunScenario`; the result is a `ChaosResult` with a
  `Verdict` of `PASS` or `FAIL` and one violation per missed bar.

Environment variables:

| Variable | Default | Description |
|---|---|---|
| `LOADTEST_STRAIT_URL` | `http://localhost:7676` | Strait API URL (match `LOADTEST_PORT` in the Makefile) |
| `LOADTEST_INTERNAL_SECRET` | `$INTERNAL_SECRET` | API auth secret |
| `LOADTEST_DATABASE_URL` | `$DATABASE_URL` | PostgreSQL for metrics and run outcomes |
| `LOADTEST_REDIS_URL` | `$REDIS_URL` | Redis for metrics |
| `LOADTEST_QUICK` | unset | `true` for the quick validation (up to 3 min) |
| `LOADTEST_TENANTS` | `20` | Tenant count for the production simulation (full: 500 to 2,000) |
| `LOADTEST_DURATION` | `1m` for the simulation, `24h` for endurance | Duration of simulation and endurance tests (full simulation: 4h) |
| `LOADTEST_TENANT_RATE_SCALE` | `20` | Multiplies each simulated tenant's 1 to 25 runs a minute (full: 1) |
| `LOADTEST_TIME_OF_DAY` | unset | `true` applies the time of day curve to the simulation |
| `LOADTEST_FAIRNESS_RATIO`, `LOADTEST_FAIRNESS_FLOOR` | `3`, `100ms` | LOAD-004 bound |
| `LOADTEST_SETTLE` | `2m` | How long accepted runs get to start or end before they count as lost |
| `LOADTEST_BREAK_*` | see the table above | LOAD-005 steps |
| `LOADTEST_ERROR_RUNS` | `5` | Runs of each error scenario |
| `LOADTEST_BACKPRESSURE_*` | see the table above | LOAD-007 cap, refill, rate, duration and bounds |
| `LOADTEST_TARGET_RATE` | auto | Overrides the endurance target rate |
| `LOADTEST_POSTGRES_CONTAINER` | `strait-postgres` | Container the chaos scenarios kill for Postgres |
| `LOADTEST_REDIS_CONTAINER` | `strait-redis` | Container the chaos scenarios kill for Redis |
| `LOADTEST_STRAIT_CONTAINER` | `strait-api` | Container the chaos scenarios kill for Strait |
| `LOADTEST_RUN_EVENT_FLOOD_EVENTS` | `10000000` | Run events the `run_event_flood` scenario inserts |
| `LOADTEST_UNSIGNED_DISPATCH` | unset | `true` creates jobs without an endpoint signing secret |
| `LOADTEST_ENDPOINT_SIGNING_SECRET` | random per process | Fixed signing secret, so a later process reuses jobs an earlier one created |

Results go to `internal/loadtest/loadtest-results/<timestamp>/` as JSON and JSONL (gitignored).

## Hides

How a scenario is ramped (step sizes, ceilings, spike injection), how metrics are sampled, how
reports are rendered, and how the chaos actions reach Docker (`docker kill` and `docker start`
by exact container name).

## Seams

None. Chaos actions call the `docker` CLI directly; `listDockerContainerNames` is a variable so
a unit test can replace it.

## Edges

Imports `internal/domain`, `internal/publicid` (the UUID of a public id, for the database reads),
`internal/testutil` (the deterministic `ID` for fixture ids), and the
generated worker-plane protobuf package (`workers/proto/workerv1`) only; it reaches Strait through HTTP, Postgres, and Redis. Imported
by its own tests and `cmd/report`. It does not import `internal/rest`, so a harness bug cannot
share a defect with the code it measures.

## Data

Owns no tables. It creates its projects and jobs through the API, and LOAD-007 writes the
`project_rate_limits` row of its own project. It reads `runs` for run outcomes and start times, and `pg_stat_activity`,
`pg_locks`, and the reaper counter `strait_reaper_operations_total` from `/metrics`. Chaos
scenarios insert and then delete their own rows in `runs` and `run_events`, marked
by the `clock_skew` or `run_event_flood` scenario in their JSON or by the `loadtest_flood`
event type; the ids are UUIDs.

## How it works

A chaos scenario (`RunScenario`):

1. Checks Strait is healthy and starts the endpoint's dispatch ledger.
2. Triggers runs at a steady rate for 30 s.
3. Applies the fault and marks when it starts and clears.
4. Keeps load on for 30 s after the fault clears, then stops it.
5. Polls Postgres for up to 10 minutes until every accepted run is terminal.
6. Computes the verdict with `evaluateChaos` against the scenario's entry in
   `chaosExpectations`.

The verdict counts runs, not trigger calls:

| Count | Source |
|---|---|
| Accepted, rejected (by reason: `http_429`, `http_503`, `transport`, `timeout`, `client_saturated`) | Trigger responses. A refused trigger is backpressure, not a lost run. |
| Lost | Accepted runs with no row, or not terminal after the settle window (`runs.state`). |
| Repeated | Accepted runs the endpoint received more than once: the number of requests per `X-Run-ID` in the dispatch ledger, not the number of distinct runs. |
| Ended not completed | Terminal runs whose status is not `completed`. |
| Downtime, first progress, last finish | `finished_at` of completed runs against the fault window. |

Every scenario fails when a run is lost, when the API is unhealthy afterwards, or when no run
completes after the fault clears. Beyond that, `chaosExpectations` (`chaos_outcome.go`) holds each
pass bar and `evaluateChaos` applies it:

| Scenario | Fault | Pass bar (`chaosExpectations`) |
|---|---|---|
| `worker_sigkill` | SIGKILL `strait-api`, restart after 30 s | Last run settles within 5 min of the restart. A repeat is allowed: a hard kill mid-call makes delivery at least once. |
| `database_failover` | SIGKILL `strait-postgres`, restart after 10 s | Fault start to first completed run under 30 s; no repeats |
| `redis_total_failure` | SIGKILL `strait-redis` for 2 min | Every run completes; runs keep completing during the fault; a run stream event arrives within 10 s of Redis returning |
| `connection_pool_exhaustion` | Hold every Postgres connection slot for 30 s | First completed run within 30 s of the release; refused triggers are counted. Runs that end `failed` or `dead_letter` while no connection is free are reported in `EndedBy`, not judged. |
| `run_event_flood` | Insert `LOADTEST_RUN_EVENT_FLOOD_EVENTS` run events in one statement | Every run completes; runs keep completing; the insert lands whole or not at all |
| `disk_full` | Take every free byte of the Postgres data disk for 60 s | A write is refused for lack of space; the engine does not restart; `pg_amcheck` over every table and index is clean afterwards; first completed run within 30 s of the space returning |
| `clock_skew` | Insert 100 runs dated 24 h ahead | Every run completes; all 100 survive the reaper and none is delivered |
| `cascading_failure` | Redis killed, 10x spike, `strait-api` killed after 5 s, both restarted after 2 min | Last run settles within 10 min of the fault. A repeat is allowed, as in `worker_sigkill`. |
| `advisory_lock_hold` | Hold the reaper leader lock for 70 s, end the holder's session, then fill the lock table for 15 s | Every run completes; the reaper skips cycles while the lock is held and runs again within 45 s of the holder dying; runs keep completing |

Scenarios that kill the engine or the database mid-call (`worker_sigkill`, `database_failover`,
`cascading_failure`) do not require every run to complete: a run in flight may end failed. The
same holds for `connection_pool_exhaustion`, where the engine ends some runs while no connection
is free, and for `disk_full`, where it cannot record what a run did. The others do not interrupt a dispatch, so a run that ends another way fails them.

The chaos stack runs each service in its own container so scenarios can kill them by exact
name. The Postgres data directory is on its own ext4 image (`CHAOS_DISK_SIZE`, default 24G,
sparse) that the container mounts on a loop device, so it runs privileged. Stop the dev stack
first (same names and ports):

```bash
make loadtest-chaos-stack-up
LOADTEST_UNSIGNED_DISPATCH=true make loadtest-chaos
make loadtest-chaos-stack-down
```

`.github/workflows/chaos.yml` runs the same three steps by hand, with a smaller
`LOADTEST_RUN_EVENT_FLOOD_EVENTS` (2,000,000) so the runner's disk stays free.

## Invariants and gotchas

- `run_event_flood` is write volume, not a full disk: it proves runs keep completing while
  millions of rows are written, and that a failed insert leaves no partial rows. `disk_full`
  is the full disk.
- `disk_full` fills only a loop-mounted image no larger than 64 GiB and fails otherwise, so it
  cannot fill the disk of the machine. It runs `CREATE TABLE` and `DROP TABLE chaos_disk_probe`
  and installs the `amcheck` extension for the corruption check.
- A Postgres that runs out of room for its WAL stops and cannot start again until there is
  some. `disk_full` then stops the container, frees the space from a helper container that
  mounts the same image, and starts it again.
- The API refuses work in a project it does not know and a bare UUID in a path, so every test
  works in projects it created through the API and with the public ids the API answered. A
  database read turns them into UUIDs with `publicid.UUID`.
- Every LOAD-006 run calls an endpoint URL of its own: the health gate of an endpoint that keeps
  failing holds its later runs until they expire, and the outcome of a run would depend on the
  runs before it.
- Strait sends the run's payload as the dispatch body; `/error-scenario` reads `scenario` there.
- `LOADTEST_UNSIGNED_DISPATCH=true` creates the load test jobs without an endpoint signing
  secret. Dispatches served from the worker's job cache are sent without signature headers, so a
  signing test endpoint rejects every run after the first with 401 and the endpoint health check
  then snoozes the rest until they expire.
- `RunScenario` fails when the harness has no test server: without the dispatch ledger the
  repeat check would count nothing and pass for any engine.
- The chaos actions use exact container names, never `pkill` or a name pattern; a unit test
  reads `chaos.go` to keep it that way. Database faults stay in the test database.
- `killAndRestart` starts the container with a context detached from the scenario's, so a
  canceled scenario still brings it back for the next one.
- A load that loses a goroutine is not a result. Every generator starts its goroutines through
  `runLoad` (`load.go`) or a tick scope and returns a panic as its error; a chaos scenario adds it
  to its violations. The end of the context is how a load stops, so it is no error.
- A generator at its full rate hands operations to workers that already run. One tick task for
  each operation costs about six times as much.
- The test server listens on port 9000 and falls back to an OS-assigned port when it is taken.

## Testing

Unit tests need no stack: `make loadtest-unit`. They cover verdicts (`chaos_verdict_test.go`),
the source-level guards on `chaos.go` (`chaos_internal_test.go`), reports, metrics, and the
endpoint. The scenario tests (`TestChaosScenarios`, `TestChaosAll`, the ramps) need the stack
above or a running server. Chaos subtests are titled with the durability scenario IDs they
prove (`DUR-`), with the scenario name kept in the title so
`-run TestChaosScenarios/worker_sigkill` still selects one. Run a single scenario:

```bash
LOADTEST_UNSIGNED_DISPATCH=true go test -tags=loadtest -run TestChaosScenarios/worker_sigkill -timeout 30m -v ./internal/loadtest/...
```

File map: `harness.go` (infrastructure), `ramp.go` and `scenarios.go` (ramps and tier
scenarios), `tenant_simulator.go` (multi-tenant traffic), `endurance.go` (stability and leak
detection), `chaos.go` (scenario actions and runner), `checks.go` (what the row checks read and judge), `chaos_outcome.go` (ledger, outcome
reads, `chaosExpectations`, `evaluateChaos`), `server.go` (customer endpoint), `metrics.go`
(Go runtime, Postgres pool, and Redis samples), `report.go` and `markdown_report.go` (reports),
`worker_scenario.go` (worker-mode load), `workerfleet*.go` (a fleet of
workers for one gateway, also a command in [cmd/workerfleet](cmd/workerfleet/README.md); each worker
counts the tasks it holds, reports its free slots in its heartbeats, and the `FleetReport` keeps
`MostHeld` and `OverSlots` for the credit check of WRK-162), `audit_loadtest.go` (audit emit harness),
`queue_bloat_gate.go` and `queue_benchmark_report.go` (queue engine acceptance),
`performance_baseline_report.go` and `runtime_profiles.go` (baseline report and pprof capture).

## Changing it

- A new chaos scenario needs an entry in `AllChaosScenarios`, a case in `runChaosAction`, an
  entry in `chaosExpectations`, a title in `chaosScenarioTitles` (`loadtest_test.go`), a row in
  the table above, and verdict cases in `chaos_verdict_test.go`. A test fails when a scenario has
  no expectation.
- A new environment variable goes in the table above.
- A new `make loadtest-*` target goes in the table above and in
  [testing.md](../../docs/testing.md).
