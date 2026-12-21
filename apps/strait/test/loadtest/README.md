# test/loadtest

The load tests that run against a whole server. Two kinds live here, both behind
`-tags "loadtest,integration"`:

- Tests on an in-process API server (`server_test.go`) built like the API path of `strait`, on the
  integration containers: the route groups of LOAD-012 to LOAD-016 and the analytics rows. Rate limits
  are off; database admission control is on.
- Tests on the real binary in `all` mode (`p0_stack_test.go`, `startP0Stack`), with a recording job
  endpoint: the P0 baseline, the rows that need the engine to run the work, and the gateway load
  (`gateway_stack_test.go`).

The framework they share with the chaos and endurance harness is [internal/loadtest](../../internal/loadtest/README.md);
the whole-system benchmark is [sysbench](sysbench/README.md). How to run the suites, and what each P0 test
records, is in [testing.md](../../docs/testing.md#load-tests).

## The rows and their checks

Each test checks the expected result of its coverage row and runs once at a small size. Every size and
every bound the matrix gives no number for is a setting; its default is the small run a 4 vCPU sandbox
holds, and the row's full size is next to it.

| Row | Test | Check | Small default | Full size |
|---|---|---|---|---|
| LOAD-003 | `TestP0ThroughputCeiling` | The server is running and healthy after the ramp's knee | `LOADTEST_TIER` quick: 25, 50, 100 a second for 10 s | `LOADTEST_TIER=full` |
| LOAD-012 | `TestWorkflows_GetWorkflow`, `TestWorkflows_TriggerWorkflow` | The workflows group of the route baseline: p95 under 500 ms, p99 under 1 s, success at least 95% | baseline 100 a second for 10 s, stress 5,000 a second for 15 s | same |
| LOAD-013 | `TestRateLimitedStress` | With a per-key limit on, a stress of reads gets 429s and only 200s and 429s; the server stays healthy | `LOADTEST_RATE_LIMIT=20` per `LOADTEST_RATE_LIMIT_WINDOW_SECS=2`, `LOADTEST_RATE_LIMIT_STRESS_RATE=200` for `LOADTEST_RATE_LIMIT_STRESS_DURATION=10s` | 5,000 a second |
| LOAD-015 | `TestTriggers_WithUniqueIdempotencyKeys`, `TestTriggers_SameIdempotencyKey` | Unique keys make one run per 201; one key makes one run | the baseline, stress and spike tiers | 1,000 triggers |
| LOAD-016 | `TestSDK_HeartbeatFlood` | Every heartbeat of an open attempt is accepted, and each run's `heartbeat_at` is no earlier than its last accepted one, less `LOADTEST_HEARTBEAT_CLOCK_SKEW` (1s) | `LOADTEST_HEARTBEAT_RUNS=50`, `LOADTEST_HEARTBEAT_BEATS=40` | 1,000 runs |
| LOAD-017 | `TestRateLimitBurstThenSteady` | A burst of four windows' worth is cut at the limit with 429s that carry `X-Ratelimit-Limit`, `X-Ratelimit-Remaining` and `Retry-After`; a steady load at half the limit is never refused | as LOAD-013, steady for `LOADTEST_RATE_LIMIT_STEADY_DURATION=10s` | same |
| LOAD-018 | `TestBulkTriggerThousand` | One bulk call answers within `LOADTEST_BULK_BOUND` (5s) with a distinct run per item, all stored | `LOADTEST_BULK_ITEMS=1000` | 1,000 |
| LOAD-019 | `TestConcurrencyCapUnderParallelTriggers` | Parallel triggers on a job with `max_concurrency` make one run each, no run is called twice, the endpoint never holds more than the cap, all complete within `LOADTEST_CAP_DRAIN` (2m) | `LOADTEST_CAP_TRIGGERS=200`, `LOADTEST_CAP_LIMIT=5`, `LOADTEST_CAP_DELAY=100ms` | 200 |
| LOAD-020 | `TestWorkflowLifecycleUnderConcurrency` | A code-first workflow triggered at once, its first step failing once in each run: every run completes within `LOADTEST_LIFECYCLE_BOUND` (2m), and the run list by page names each run once, a page under `LOADTEST_LIFECYCLE_PAGE_BOUND` (1s) at p99 | `LOADTEST_LIFECYCLE_WORKFLOW_RUNS=100`, `LOADTEST_LIFECYCLE_PAGE_SIZE=25` | 5,000 runs |
| LOAD-021, PIPE-201 | `TestPipelineLifecycleUnderConcurrency` | Pipelines created and triggered at once all complete within the bound; the steps whose first call fails are retried and recover; the run list by page names each run once | `LOADTEST_LIFECYCLE_PIPELINES=10`, `LOADTEST_LIFECYCLE_RUNS=10`, `LOADTEST_LIFECYCLE_FAILING_RUNS=2` | 5,000 runs |
| LOAD-022 | `TestEventWaitsMatchOnce` | Each of many waits, one key each, takes exactly one of the two events sent at once for its key, with that key's payload; the step after it runs once | `LOADTEST_LIFECYCLE_EVENT_KEYS=100` | many events |
| LOAD-023 | `TestWebhookSubscriptions_Churn` | Create, secret rotation, list and delete at once all succeed, each under `LOADTEST_WEBHOOK_CHURN_P99` (1s) at p99, none left behind | `LOADTEST_WEBHOOK_CHURN_WORKERS=8`, `LOADTEST_WEBHOOK_CHURN_CYCLES=25` | 50 workers of 100 cycles |
| INS-093 | `TestAnalytics_PercentilesMatchRuns` | The run summary's p95 is within `LOADTEST_INS093_TOLERANCE` (2%) of the exact p95 of the rows; the p99 half is skipped, no route answers a run duration p99 | `LOADTEST_INS093_RUNS=50000` | same |
| INS-094 | `TestAnalytics_NinetyDayWindow` | A 90 day run summary answers under `LOADTEST_INS094_P99` (2s) at p99 and counts every run | `LOADTEST_INS094_RUNS=100000` | 1,000,000 |
| EVT-227 | `TestExportLag` | With the ClickHouse export on, every outbox row is exported, the lag from `created_at` to `exported_at` under `LOADTEST_EXPORT_LAG_P99` (60s) at p99 | `LOADTEST_EXPORT_RATE=50` for `LOADTEST_EXPORT_DURATION=20s` | 100 a second for 10 minutes |
| LOAD-026, WRK-162 | `TestGatewayLoad` (with `LOADTEST_GATEWAY=1`) | The gateway bounds of [gateway.md](../../docs/perf/gateway.md), and the credits: no assignment reaches a worker whose slots are all taken, no worker task open after the drain | `LOADTEST_GATEWAY_WORKERS=500`, `LOADTEST_GATEWAY_HOLD=1m` | 10,000 workers for 10m |

LOAD-024 is `TestLoadStore_RacingTransitionsLoseNoUpdate` in `internal/e2e`, and EVT-135 is
`TestWebhookDeliveryFirstAttemptP99` in `internal/webhook`; LOAD-004 to LOAD-007 are in
[internal/loadtest](../../internal/loadtest/README.md).

## Gotchas

- A request with the internal secret is never rate limited, so the rows that expect 429
  (`limits_test.go`) start their own server with a low per-key limit and send with an API key.
- Database admission control answers a burst of triggers with 429 and `Retry-After`. The rows that
  send bursts (`triggerAll`, `doPatient`) send a refused request again after a second, as a client
  does; a 429 is not a failure there.
- The endpoint circuit opens after 5 failures in a row to one URL (`dispatch.DefaultCircuitFailureThreshold`)
  and holds the endpoint's runs for a minute. A row that makes calls fail gives each failing job a URL
  of its own and keeps the failures under the threshold, so it measures the retry and not the circuit.
- `UpdateRunStatus` answers success to a move another caller already made. LOAD-024 counts the moves
  written, one `run.state_changed` outbox row each, not the successes.
- `worker_tasks` times are `now()`, the start of each transaction, and a worker frees its slot when it
  sends a result, before the server writes it. Intervals from those times overlap without a worker
  holding more than its slots, so WRK-162 counts the tasks a worker holds on the worker.
