# Load Testing Framework

Measure Strait's performance limits. Tests progressively increase load to find throughput ceilings, concurrency limits, and stability issues.

## Source Of Truth

| Area | Source |
|---|---|
| Make targets | `apps/strait/Makefile` |
| Test entrypoints | `loadtest_test.go` |
| Scenarios | `scenarios.go` |
| Report generation | `report.go` |
| Results directory | `loadtest-results/` |

## Quick Start

From `apps/strait/`:

```bash
# 1. Start Postgres and Redis (see apps/strait/ docker compose up -d)
make dev-up

# 2. Start Strait configured for load testing
make loadtest-server

# 3. Run the 15-minute quick validation
make loadtest-quick
```

That's it. The quick validation ramps from 10 to ~100 jobs/sec and finds your
approximate throughput ceiling.

Start with `loadtest-quick` to find your approximate ceiling. If you need precise
numbers, run `loadtest-throughput` and `loadtest-concurrency`. For production
validation, run `loadtest-endurance`.

## All Commands

```bash
make loadtest-server       # Start Strait configured for load testing
make loadtest-quick        # 15-min quick validation (CI-friendly)
make loadtest-throughput   # Find max sustained throughput (up to 2h)
make loadtest-concurrency  # Find max concurrent connections (up to 1h)
make loadtest-endurance    # 24h stability test at 70% ceiling
make loadtest-chaos        # Run all chaos engineering scenarios
make loadtest-errors       # Test all 12 error scenarios
make loadtest-all          # Run quick + throughput + concurrency
make loadtest-report       # Generate HTML/JSON report from results
make loadtest-unit         # Run unit tests for the framework itself
make loadtest-flush        # Delete queued/running load test job runs from Postgres
```

Note: The `make loadtest-*` targets are defined in the loadtest Makefile at `apps/strait/Makefile`. Run them from the `apps/strait/` directory.

## Test Tiers

| Tier | Test | Duration | What It Finds |
|------|------|----------|---------------|
| 0 | Quick Validation | 15 min | Approximate throughput ceiling |
| 1 | Throughput Ceiling | ~1-2h | Exact max jobs/sec before breaking |
| 2 | Concurrency Ceiling | ~1h | Max concurrent connections |
| 3a | Multi-Tenant Simulation | 4-8h | Real production behavior with 500-2000 tenants |
| 3b | Breaking Point | 2-6h | Exact tenant count where system degrades |
| 4 | Endurance | 24-72h | Memory leaks, goroutine leaks, performance drift |
| 5 | Chaos Engineering | ~4h | Recovery from failure scenarios |

## Chaos Scenarios

Each chaos scenario runs 30 s of steady load, applies a fault, keeps load on
for 30 s after the fault clears, stops load, and waits up to 10 minutes for
every accepted run to settle. The verdict is computed from outcomes, not from
the chaos action returning without an error:

| Count | Source |
|---|---|
| Accepted, rejected (by reason: `http_429`, `http_503`, `transport`, `timeout`, `client_saturated`) | Trigger responses. A refused trigger is backpressure, not a lost run. |
| Lost | Accepted runs with no row, or not terminal after the settle window (`job_run_read_state`). |
| Repeated | Accepted runs the test endpoint received more than once (dispatch ledger keyed by `X-Run-ID`). |
| Downtime, first progress, last finish | `finished_at` of completed runs against the fault window. |

Every scenario fails when a run is lost, when the API is unhealthy afterwards,
or when no run completes after the fault. The per-scenario bars live in
`chaosExpectations` (`chaos_outcome.go`):

| Scenario | Fault | Pass bar |
|---|---|---|
| `worker_sigkill` | SIGKILL `strait-api`, restart after 30 s | Last run settles within 5 min of the restart; a repeat after the kill is allowed (at-least-once delivery) |
| `database_failover` | SIGKILL `strait-postgres`, restart after 10 s | Fault start to first completed run under 30 s; no repeats |
| `redis_total_failure` | SIGKILL `strait-redis` for 2 min | Runs keep completing; a run stream event arrives within 10 s of Redis returning |
| `connection_pool_exhaustion` | Hold every Postgres connection slot for 30 s | First completed run within 30 s of the release; refused triggers are counted |
| `disk_pressure` | Insert `LOADTEST_DISK_PRESSURE_EVENTS` (default 10,000,000) run events in one statement | The insert lands whole or not at all; runs keep completing |
| `clock_skew` | Insert 100 runs dated 24 h ahead | All survive the reaper and none is delivered |
| `cascading_failure` | Redis killed, 10x spike, `strait-api` killed after 5 s, both restarted after 2 min | Last run settles within 10 min of the fault |
| `advisory_lock_hold` | Hold the reaper leader lock for 70 s, end the holder's session, then fill the lock table for 15 s | The reaper skips cycles while the lock is held and runs again within 45 s of the holder dying; runs keep completing |

The chaos stack runs each service in its own container so scenarios can kill
them by exact name. Stop the dev stack first (same names and ports):

```bash
make loadtest-chaos-stack-up
LOADTEST_UNSIGNED_DISPATCH=true make loadtest-chaos
make loadtest-chaos-stack-down
```

`LOADTEST_UNSIGNED_DISPATCH=true` creates the load-test jobs without an
endpoint signing secret. Dispatches served from the worker's job cache are
sent without signature headers today, so a signing test endpoint rejects every
run after the first with 401 and the endpoint health check then snoozes the
rest until they expire.

## Monitoring Pipeline

Strait exports telemetry through several channels:

| Signal | Destination | Notes |
|--------|------------|-------|
| Metrics (Prometheus) | Grafana Cloud via OTel collector | 45+ custom metrics, scraped every 5s |
| Traces (OTLP) | Grafana Cloud / ClickHouse | Spans include `deployment.environment` |
| Structured logs (OTLP) | ClickHouse via OTel collector | slog records bridged through `otelslog` |
| Error tracking | Sentry | Environment-aware, PII-scrubbed |
| Customer run events | ClickHouse | Batch-exported via async exporter |
| Log drains | Customer webhooks | Worker dispatches events to configured endpoints |

All OTel resources include `service.name` and `deployment.environment` attributes
so metrics, traces, and logs can be correlated and filtered by environment.

## Architecture

```text
  loadtest_test.go          Test entrypoints (TestQuickValidation, etc.)
       │
       ├── harness.go       Infrastructure: DB pool, Redis, HTTP server, metrics
       ├── ramp.go          Throughput and concurrency ramp engines
       ├── scenarios.go     Pre-configured test scenarios per tier
       ├── tenant_simulator Multi-tenant traffic with Poisson + time-of-day
       ├── endurance.go     24-72h stability with spike injection + leak detection
       ├── chaos.go         8 chaos scenarios (worker kill, DB failover, etc.)
       ├── metrics.go       Go runtime, Postgres pool, Redis stats (JSONL output)
       ├── server.go        Test HTTP server with 6 endpoints
       └── report.go        HTML/JSON/PDF report generation
```

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `LOADTEST_STRAIT_URL` | `http://localhost:7676` | Strait API URL (must match `LOADTEST_PORT` in Makefile) |
| `LOADTEST_INTERNAL_SECRET` | `$INTERNAL_SECRET` | API auth secret |
| `LOADTEST_DATABASE_URL` | `$DATABASE_URL` | PostgreSQL for metrics |
| `LOADTEST_REDIS_URL` | `$REDIS_URL` | Redis for metrics |
| `LOADTEST_QUICK` | - | Set `true` for 15-min quick validation |
| `LOADTEST_TENANTS` | `500` | Tenant count for production simulation |
| `LOADTEST_DURATION` | `4h` | Duration for simulation/endurance tests |
| `LOADTEST_TARGET_RATE` | auto | Override target rate for endurance |
| `LOADTEST_POSTGRES_CONTAINER` | `strait-postgres` | Docker container name the chaos scenarios expect for the Postgres service (used by `chaos.go` failover/kill scenarios) |
| `LOADTEST_REDIS_CONTAINER` | `strait-redis` | Docker container name the chaos scenarios expect for the Redis service |
| `LOADTEST_STRAIT_CONTAINER` | `strait-api` | Docker container name the chaos scenarios expect for the Strait API service |
| `LOADTEST_DISK_PRESSURE_EVENTS` | `10000000` | Run events the `disk_pressure` chaos scenario inserts |
| `LOADTEST_UNSIGNED_DISPATCH` | - | Set `true` to create jobs without an endpoint signing secret (see Chaos Scenarios) |
| `LOADTEST_ENDPOINT_SIGNING_SECRET` | random per process | Fixed endpoint signing secret, so a later test process can reuse jobs an earlier one created |

## Results

Results are written to `internal/loadtest/loadtest-results/<timestamp>/`:

```text
loadtest-results/2026-03-20T09-53-12/
  quick_validation.json
  throughput_ceiling.json
  concurrency_ceiling_http.json
  metrics_2026-03-20T09-53-12.jsonl
```

Generate a report:

```bash
make loadtest-report
# Output: loadtest-results/report.html, loadtest-results/report.json
```

## Running Individual Tests

If you prefer running tests directly:

```bash
# Quick validation
LOADTEST_QUICK=true go test -tags=loadtest -run TestQuickValidation -timeout 15m -v ./internal/loadtest/...

# Throughput ceiling
go test -tags=loadtest -run TestThroughputCeiling -timeout 2h -v ./internal/loadtest/...

# Concurrency ceiling
go test -tags=loadtest -run TestConcurrencyCeiling -timeout 1h -v ./internal/loadtest/...

# Specific chaos scenario
go test -tags=loadtest -run TestChaosScenarios/worker_sigkill -timeout 30m -v ./internal/loadtest/...

# Error scenarios
go test -tags=loadtest -run TestErrorScenarios -timeout 1h -v ./internal/loadtest/...

# Production validation (requires LOADTEST_STRAIT_URL pointing to deployed instance)
LOADTEST_STRAIT_URL=https://your-strait-instance go test -tags=loadtest -run TestProductionValidation -timeout 1h -v ./internal/loadtest/...

# Multi-tenant production simulation (4-8h)
LOADTEST_TENANTS=2000 LOADTEST_DURATION=8h go test -tags=loadtest -run TestProductionSimulation -timeout 10h ./internal/loadtest/...

# Breaking point: adds tenants until the system degrades (2-6h)
go test -tags=loadtest -run TestBreakingPoint -timeout 12h ./internal/loadtest/...

# Endurance weekend: 70% of throughput ceiling for 72h
go test -tags=loadtest -run TestEnduranceWeekend -timeout 74h ./internal/loadtest/...
```

## Test Server Endpoints

The harness starts a local HTTP server on port 9000 with these endpoints:

| Endpoint | Behavior |
|----------|----------|
| `POST /fast-echo` | Returns payload immediately (<1ms) |
| `POST /slow-process` | 1-5s random delay |
| `POST /variable-load` | 100-2000ms with CPU busy-wait |
| `POST /flaky` | 20% failure rate, 50-250ms |
| `POST /memory-heavy` | ~100KB response |
| `POST /cost-reporter` | Simulated external service cost metadata |
| `GET /health` | Server health check |
| `GET /stats` | Request counters per endpoint |
