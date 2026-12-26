# crash

The crash harness. It runs the real `strait` binary (`api`, `engine`, `gateway`, or `all` mode) against
Postgres and Redis from testcontainers, kills its processes with SIGKILL at kill points and at
random times, restarts them, and checks from the database that no run is lost, stuck, or
repeated beyond its idempotency key. Only crash tests call it; no product code imports it.

## Interface

Everything except `doc.go` builds only with `-tags crash`, so `go doc` shows nothing: read the exported names in the
files named here.

The stack itself, its processes, the customer endpoint, and the clock overlay live in
[`internal/testutil/stack`](../testutil/stack/README.md), which the end-to-end journeys share. `stack.go` here names
them with type aliases. The crash `Stack` embeds `*stack.Stack` and adds the exclusion of runs from the checks and the
helpers below.

- **Stack** (`stack.go`). `Start(tb, Config) *Stack` brings up Postgres and Redis, an empty database, a fake customer
  endpoint, and `Config.Processes` (default `api`, `engine-1`, `engine-2`). The processes connect as the application
  role `strait_app`; `Stack.DB` is the owner's. `Stop` runs on `tb.Cleanup`: helpers register with the stack, not with
  the test. A goroutine of a helper that panicked fails the test there.
- **Process** (`testutil/stack`). `Kill()` is SIGKILL, `Terminate(ctx)` SIGTERM and then SIGKILL, `Pause()` and
  `Resume()` SIGSTOP and SIGCONT. `SelfKilled()` says that the last exit was a kill point. The HTTP port survives
  restarts.
- **Runs and load** (`client.go`, `jobs.go`, `load.go`). `TriggerRun(ctx, jobID, key)` retries with its key until `ctx`
  ends and gives up on client errors other than 409 and 429; `TriggerOnce` sends one request. `StartLoad` and
  `StartPipelineLoad` trigger at a steady rate. `Load.Stop()` panics when a trigger did, because the load then ended
  early.
- **Recorders** (`gate.go`, `calltap.go`, the endpoint). All log the same `Call` and share `Calls()`, `CallsFor(key)`,
  `WaitFor` and `ByKey`. `NewGate()` sits in front of the endpoint and holds or fails calls; `NewCallTap()` proxies to
  it and records what is in flight. `Stack.NewEndpoint(cfg)` makes another endpoint that the invariant check counts too.
- **Invariants** (`invariants.go`). `WaitFinished(ctx, accepted, timeout, ...CheckOption) (Report, error)` polls until
  every run is terminal. `Report.Problems()` is empty when no accepted run is missing, every run completed, no key made
  two runs, every completed run has an effect, no key has two effects, and no effect matches an unknown run.
  `AllowStatuses(...)` and `AllowAnyTerminal()` opt out of "every run completed". `Report.RepeatedCallKeys` counts calls
  after an answered 2xx call for the same key, so a deduping endpoint still shows a run dispatched twice.
- **Kills** (`kills.go`). `RunKills` SIGKILLs a random target at random gaps. `RunScheduledKills` leaves no chance in the
  kill points: one target at a time is armed with one point at probability 1, in a fixed order, and a point no run
  reaches fails the loop. Only the gaps and the victims are random, drawn from `STRAIT_CRASH_SEED`, so a run repeats.
  In every loop an exit that no kill point and no signal of the harness caused is `Unexpected`, and a test asserts that
  it is zero. `STRAIT_CRASH_KILLS` sets the number of kills.
- **Pipelines** (`pipeline.go`, `chain.go`, `pipeline_status.go`). `WaitPipelinesFinished` checks the step shape,
  repeated step starts, and that step and run agree. `CreateChain` makes a pipeline whose calls reach the endpoint in
  step order.
- **Approvals and event waits** (`outbox_waits.go`). `AtApprovalDecision()`, `AtWaitCreation()` and
  `AtWaitClosing(status)` are gate points held at commit, for writes inside a longer transaction.
- **Code-first workflows** (`workflow.go`, `workflow_trace.go`, `objects.go`). `StartWorkflowApp` serves workflows with the
  real client of the protocol (`internal/workflowclient`) and registers them. Its steps count each try and make their
  effect once per key, as a customer that dedupes by key does. `WatchWorkflows(t, shapes)` logs every committed move of a
  workflow run and every journal write with triggers in the schema `tracelog`, so the recording goes on across kills, and
  checks each run against `specs/workflowcall` when the test ends. `StartObjectStore(tb)` is a bucket that speaks the part
  of S3 the value store uses.
- **Outages** (`outage.go`, `postgres_failover.go`, `postgres_replica.go`). `DatabaseOutage`, `ProxyPostgres` and
  `StartOnPair` are three ways to lose Postgres: see the gotchas for when to use which. `NewPartition` is a TCP proxy
  that carries nothing after `Stop(direction)` and closes no socket, while `PostgresProxy` closes connections.
- **Fake worker** (`grpcworker.go`). `StartWorkerClient` is a worker over gRPC. `Drain(ctx)` shuts it down as an SDK does,
  which waits for the gateway's confirmation. `GatewayProcesses(n)` is an `api`, an `engine` and n gateways,
  `InProcessGateways(n)` n `all` processes that dispatch to their own streams.
- **Singletons** (`singletons.go`). `ThreeEngines()` is one `api` and three `engine` processes: set `DB_MAX_CONNS` to 16
  with it, or the shared Postgres runs out of connections. `ProxyEach` puts each process behind a proxy of its own, which
  is how `WaitHolder` knows who holds a lock. `SilenceSession` ends that session without telling the process, so two
  processes lead until its ping times out.
- **Event outbox and relay** (`outbox_relay.go`). `HoldRelayAt(ctx, point)` stops a pass inside the database,
  `FailRelayDelivery` makes one run's notification fail until repaired, and `LockRelayFence` and `RelayStandIn.TakeOver`
  move the fence as a successor would. `WaitRelayTakeover` is bounded by `RelayFailoverBound`, 45 s.
- **Clocks** (`timers.go`). `Process.UseClock(binary, clock)` skews one process's wall clock.

## Hides

Through `testutil/stack`: how the binary is built and configured: the environment (short lease timings, private endpoints
allowed, gRPC off, rate limits off), free port choice, process groups, and log
scanning for readiness and kill point hits.

## Seams

- Kill points: `internal/crashpoint`. Real seam, two adapters chosen at build time (no-op, and
  self-SIGKILL with `-tags crash`).
- Customer side: `Endpoint`, `Gate`, `CallTap`, and the fake worker are adapters at the
  customer seam: the first three stand in for an HTTP endpoint and the fake worker for a worker
  on the gRPC plane.
- The clock: `ClockBinary` is a second adapter of `time.Now` for one process.

## Edges

Calls `internal/testutil/stack` (the stack, its processes, the endpoint and the clock),
`internal/testutil` (shared containers), `internal/crashpoint` (point names and the hit
marker), `internal/domain` (run states), `internal/store` and `internal/clickhouse`
(reading what the processes wrote), `internal/events` (publishing and the live update
channels), `internal/workflowclient` (the customer side of a workflow call), and
`internal/workers/proto/workerv1` (the gRPC worker plane, for the fake worker),
and reads Redis for live updates. It talks to the binary through its HTTP API, its gRPC worker plane,
its environment, signals, and its logs. Nothing imports it.

## Data

Owns no table of the engine. Each stack creates and drops its own database and reads `runs` and
its attempts, slots, and timeline, the pipeline tables, and the outbox and its sinks for the
projects it created. The relay gates add the table `crash_relay_gates` and triggers to that
database.

## How it works

1. `Start` creates the database and starts the processes with the harness environment.
2. A test creates a job or pipeline and starts a load, or triggers runs itself.
3. `RunKills` or `KillAll` kills processes; processes armed with `STRAIT_CRASHPOINTS` also die at
   kill points on the run path. Every dead process restarts.
4. The load stops; `WaitFinished` waits up to the recovery bound and returns the `Report`.

## Invariants and gotchas

- A workflow recording pins every call on the line of each claim: the earlier calls over, each stopped after its
  last save. A save of an old claim after the next claim then matches no step of `specs/workflowcall`, and a long
  run stays inside the checker's limit. A run of a workflow with more than one wait is not checked (the model has one).
- `KillAll` starts the processes again. A test that needs them down for a while kills each with `Kill`.
- Row level security is armed to raise on a statement that reaches a tenant table with neither a
  project nor the platform scope (`testutil.TripUnscopedAccess`), and `Stop` fails the test when
  one did. An empty result would otherwise pass for nothing to do. A policy is only evaluated on a
  row a statement scans, so `scope_test.go` fills every tenant table before it drives the server.
- The database is the source of truth: a run is created when its row exists, even when the
  trigger response was lost to a kill. The ledgers key calls on the run ID (`X-Run-ID`), and
  record the engine's `Strait-Idempotency-Key` on each call for the tests that check it.
- Calls and effects differ. A deduping endpoint applies one effect per key by design, so a test
  that claims a run is dispatched once asserts on calls (`RepeatedCallKeys`) and one that claims
  an idempotent outcome asserts on effects (`RepeatedEffects`).
- A known miss never skips a test: `knownMiss(t, bug)` reports strict mode and the caller asserts
  only then, so the assertions after it still run.
- Each test binary starts its own Postgres and Redis containers: `TestMain` sets
  `STRAIT_TEST_CONTAINER_SCOPE` to a per-process value unless the caller set one. The shared
  test containers are keyed by the module path, so without a scope every `go test` in the checkout
  reuses one pair, the process that created it removes it on exit, and a stack still using it
  loses its database (calls stop, every later test fails at once with "connection refused"). Two
  runs would also share one Redis database that each flushes when a stack stops.
- One engine process reaps at a time, through a session advisory lock it holds for a whole reaper
  cycle. A process paused with SIGSTOP inside a cycle keeps the lock, and no other process reaps
  until it resumes, so a test that expects another process to take over a stalled one's runs
  pauses it with `PauseOutsideReaperCycle`, which checks the lock is not the paused process's.
  The loop that releases due retries holds a lock for one transaction in the same way; the server
  ends that idle transaction after `DB_IDLE_IN_TRANSACTION_TIMEOUT` (30 s), which is longer than
  the stalls here, so the helper avoids it too.
- Lease timings: `HEARTBEAT_INTERVAL=1s`, `STALE_THRESHOLD=4s`, `REAPER_INTERVAL=1s` (the config
  validator needs `STALE_THRESHOLD >= 3 x HEARTBEAT_INTERVAL`). A run killed many times retries
  with the reaper's stale backoff, so recovery after a long loop takes minutes.
- `ScheduleRuns` uses the single trigger route (the bulk route answered 500 for scheduled items on
  a fresh stack) at 400 a second with 8 in flight. More in flight turns into 429 "trigger
  admission busy"; a faster rate drains the project enqueue token bucket (1,000 burst, 500 a
  second), and a throttled trigger leaves its idempotency key locked for over a minute.
- The first enqueue of a new project can lose a race to create its PgQue queue
  (`queue_name_uq`); the trigger helpers retry with the same key and absorb it. A held call of a
  paused process is answered into its socket, so the process acts on it after SIGCONT.
- The gate reads a call's body before it holds the call: Go's server only sees the caller's
  connection close after the body is read, so a held call of a killed process is marked abandoned
  only then.
- `DatabaseOutage` is a server-side refusal (`ALTER DATABASE ... ALLOW_CONNECTIONS` plus
  `pg_terminate_backend`): the processes stay as they are, and the harness's own pool is cut too
  until the database reopens. `PostgresProxy.Failover` cuts the TCP path between the processes
  and Postgres, needs the processes restarted through the proxy, and keeps `Stack.DB` alive, so a
  test can read the database during the outage. Use the first for a primary failing over, the
  second when the check must run while the processes cannot reach Postgres. Use `StartOnPair` when
  the server itself has to die and another one take over. There every connection, `Stack.DB` too,
  goes through the proxy, so the harness cannot read the database between the kill and the promotion.
- `ClockBinary` builds the binary with `time.Now` patched through `go build -overlay`, once per
  test binary, in about a minute on 4 vCPU. Only the wall clock moves; monotonic time stays real,
  as when an operating system steps its clock. Go reads the clock through the vDSO, so libfaketime
  cannot do this. A process applies a new offset within 50 ms and acknowledges it in a file, and
  `Clock.WaitApplied` waits for that. `STRAIT_CRASH_PREBUILD=1` makes the test binary run only
  that build, which is how the CI cache job keeps it.
- The fake worker reports each task it dropped without a result as an `abandoned` in-flight task
  on reconnect, as the SDK does; without it the gateway keeps the run `running`. Its `Kill`
  closes the connection instead of signalling a process. Worker-mode runs make no endpoint call,
  so `Report.Problems()` counts them as completed without an effect; check the fake worker's
  ledger instead.
- The stream of a killed gateway keeps its place in the worker limits for up to 20 s, and
  one API key may have 100. A test that kills gateways many times takes `roomyGateways`, or its
  workers are refused after enough kills and reconnect in a loop.
- An engine picks workers from a view up to 200 ms old, with the few workers a test has. A test that has to
  know which gateway gets a run waits `routeView` after a worker connected or left.
- `DeliverySinks` is one receiver for webhook, notification, and log drain requests, keyed by the
  delivery id (or the drain's `Idempotency-Key`), so `TestDeliveryKills` can compare what reached
  the customer with the delivery rows after kills at the six delivery kill points, and
  `TestLogDrainKills` with the run events. The log drain sender has no `ALLOW_PRIVATE_ENDPOINTS`
  opt-in: that test lists `127.0.0.1` in `LOG_DRAIN_ALLOWED_PRIVATE_HOSTS`. The sink refuses the
  first send of every tenth drain batch, so workers that outlive the kills must keep a batch whose
  send failed. A failed send doubles the drain's wait for its next claim up to five minutes.
- `RunScheduledKills` arms one process at a time, so it fits work that each armed process is sure
  to get. Work that one lease hands to whichever process asks first needs `RunSharedKills`, which
  arms all of them with the same point. A log drain batch is such work: both workers are woken by
  the same notification, and the one restarted to be armed mostly loses the claim.
- Goroutines: every helper's goroutines end through its owner, which is `Stop` of the helper or
  the stack's closers, and a process's log readers end when the process exits. `RunKills` polls in
  the caller's goroutine. A helper starts them with `goroutines` (`stack.Goroutines`), never with a
  bare `go`, so that a panic in one reaches the test.
- Signals go to the process group. The harness is Unix only (`syscall.Kill`). Run crash tests in
  one `go test` call: the shared Postgres container is removed by the previous binary's reaper.
- `TestMain` removes the built binaries and clock build directories after the run.

## Testing

How to run, kill counts, strict mode, and known misses are in
[testing.md](../../docs/testing.md#crash-tests). Default runs use the short lease (a stale threshold of 4 s and a reaper
interval of 1 s); `STRAIT_CRASH_LEASE=production` starts every process with the shipped ones. `STRAIT_CRASH_BINARY` names
a binary to use in place of building one.

Scenario ID prefixes: `DUR`, `RUNS` for runs, `PIPE` for pipelines, `EVT` for the outbox, `TRIG` for schedules, `WRK` for
gateways and workers, and `REC` for the Record. A test names its IDs, so search for the ID to find it. What the bars of
the run path ask for:

- `p0_bar_test.go` and `p0_bar_pipeline_test.go` first run `sweepKillPoints`, which arms one kill point of the run path at
  a time and drives it until it fires, so every point is required, not left to the random kills.
- In `p3_bar_test.go` a run finishes only as completed, or as dead_letter with reason crash after its attempts, and its
  key is honored once and carried unchanged. `bar_inventory_test.go` checks that each bar names a test that exists.
- The job bars set `barStartWindow`, because a run with the default start window expires behind an endpoint circuit
  that stays open.
- `postgres_test.go` and `runs_key_sweep_test.go` age rows and then restart the workers, because a restarted worker makes
  one pass of every retention job.

## Changing it

A new kill point goes in `internal/crashpoint` (`Names()` and its README) and at its call site.
A change to the harness API updates this README and every crash test that uses it. New
environment the binary requires goes in `Stack.baseEnv`.
