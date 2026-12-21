# crash

The crash harness. It runs the real `strait` binary (`api`, `engine`, `gateway`, or `all` mode) against
Postgres and Redis from testcontainers, kills its processes with SIGKILL at kill points and at
random times, restarts them, and checks from the database that no run is lost, stuck, or
repeated beyond its idempotency key. Only crash tests call it; no product code imports it.

## Interface

Everything except `doc.go` builds only with `-tags crash`.

The stack itself, its processes, the customer endpoint, and the clock overlay live in
[`internal/testutil/stack`](../testutil/stack/README.md), which the end-to-end journeys share.
`stack.go` here names them with type aliases (`Config`, `ProcessSpec`, `Process`, `Endpoint`,
`Clock`, ...), so a crash test reads as before. The crash `Stack` embeds `*stack.Stack` and adds
what only crash tests use: the exclusion of runs from the checks and the helpers below.

**Stack** (`stack.go`, over `testutil/stack`)

- `Start(tb, Config) *Stack` brings up Postgres and Redis (shared `testutil` containers), an
  empty database, a fake customer endpoint, and `Config.Processes` (default
  `DefaultProcesses()`: `api`, `engine-1`, `engine-2`). The first process migrates alone, then
  the rest start together. `Config.Env` adds environment to every process,
  `ProcessSpec.Env` to one; `Config.ReadyTimeout` bounds each start (60 s).
- The processes connect as the application role `strait_app` and validate the migrations the
  harness ran as the owner (`testutil/stack`). `Stack.DB` stays the owner's.
- `Stop` runs on `tb.Cleanup`: it kills every process, runs the closers of the helpers below
  (gates, taps, loads, approvers, proxies, extra endpoints), then logs the last 200 lines of each
  process when the test failed. Helpers register with the stack, not with the test. A goroutine of
  a helper that panicked fails the test there, and the steps after it still run.
- `Process(name)`, `Processes()`, `ProjectID()`, `DB` (a pool for checks), `Endpoint`.
- `stack.Binary(tb)` builds `strait/cmd/strait` with `-tags crash` once per test binary, or uses
  `STRAIT_CRASH_BINARY`. `STRAIT_CRASH_LEASE=production` starts every process with the shipped
  stale threshold and reaper interval; unset or `short` keeps 4 s and 1 s.

**Process** (`testutil/stack`): one strait process; its HTTP port survives restarts.

- `Name()`, `BaseURL()`, `ServesAPI()`, `Start(ctx)` (waits until ready), `Restart(ctx)`.
- `Kill()` (SIGKILL, bounded wait), `TryKill()` (also says whether it sent a signal; false
  when the process had already exited), `Terminate(ctx)` (SIGTERM, then SIGKILL),
  `Pause()` and `Resume()` (SIGSTOP and SIGCONT; `Pause` returns once every thread of the
  process has stopped).
- `Stack.PauseOutsideReaperCycle(ctx, p)` pauses `p` at a moment it holds neither the reaper's
  advisory lock nor the due-run activation lock; `Stack.DescribeDatabase(ctx, runIDs...)` reports
  open transactions, advisory locks, and run state for a failure message.
- `Running()`, `Exited()`, `SelfKilled()` (the last exit was a kill point), `CrashpointHits()`,
  `RefusedStatementLogs()` (log lines about a statement row level security refused),
  `Starts()`, `ExitCode()`, `LogTail()`, `SetEnv(key, value)` and `UnsetEnv(key)` (from the next start).

**Runs and load** (`client.go`, `jobs.go`, `load.go`)

- `CreateJob(ctx, JobSpec)` and `CreateJobWith(ctx, JobSpec, JobOptions{EndpointURL, Fields})`
  create an HTTP job (10 attempts, 30 s timeout); every job the harness makes goes through the
  second. The engine ignores a job's `retry_strategy`, so none is sent.
- `TriggerRun(ctx, jobID, key)` sends `Idempotency-Key: key` and retries with it until ctx
  ends: it gives up on 400, 422, and other client errors and retries 409, 429, 5xx, and
  transport errors. `TriggerOnce` sends one request and returns its status.
- `StartLoad(ctx, LoadConfig)` (20 runs a second) and `StartPipelineLoad(ctx,
  PipelineLoadConfig)` (2 a second) trigger at a steady rate. `Load.Stop()` returns copies of
  the accepted and failed keys and may be called again; it panics when a trigger did, because the
  load then ended early. The stack ends a load left running.
- `JobRuns`, `WaitRunStatus` (a timeout wraps `ErrRunNotFinished`), `ScheduleRuns`.

**Recorders** (`testutil/stack` for the endpoint and the call log, `gate.go`, `calltap.go`): all four log the same
`Call` (key, idempotency key, attempt, arrival and answer times, status, effect, signed, and the gate's
`Forwarded`, `Abandoned`, `Failed`) and share `Calls()`, `CallsFor(key)`, `WaitFor(ctx, what,
pred)`, `WaitCalls(ctx, n)`, and `ByKey(calls)`; the endpoint and gate also share `Hold()`,
`HoldFrom(attempt)`, and `Release()`. Each has `URL()`.

- `EndpointConfig{Dedupe, FailRate, FailAttempts, MaxLatency}`: `Effects()` counts effects per
  key. `Stack.NewEndpoint(cfg)` makes another endpoint whose calls and effects the invariant
  check counts with `Stack.Endpoint`'s.
- `NewGate()` sits in front of the endpoint: it records a call on arrival, holds it, fails it
  with `Fail(on)` (500) or `FailWith(status)`, and forwards it on release; `WaitAbandoned(ctx, i)`.
- `NewCallTap()` proxies to the endpoint and records start and end: `InFlight(key)`,
  `InFlightCount()`, `WaitInFlight(ctx, key)`, `FirstStartAfter(key, at)`.

**Invariants** (`invariants.go`)

- `WaitFinished(ctx, accepted, timeout, ...CheckOption) (Report, error)` polls until every run
  is terminal, then checks. `Report.Problems()` is empty when no accepted run is missing,
  every run completed, no key made two runs, every completed run has an effect, no key has two
  effects, and no effect matches an unknown run.
- `AllowStatuses(...)` and `AllowAnyTerminal()` opt out of "every run completed", for scenarios
  that expect failures. `Report.RepeatedCallKeys` counts calls after an answered 2xx call
  for the same key, so a deduping endpoint still shows a run dispatched twice.
- `Runs(ctx)` reads every run row. `Percentile(ds, p)` is the nearest-rank percentile.

**Pipelines** (`pipeline.go`): `CreatePipeline(ctx, PipelineSpec)` builds `prepare`, then
`branch-taken` (runs when `prepare` completed) and `branch-skipped` (only when it failed), the
approval step `approve` when `Approval` is set, then `finish`. `TriggerPipeline` keys the run in
the payload field `pipeline_key`. `ApproveStep`, `StartApprover(ctx, interval)`,
`PipelineRuns`, `PipelineRun`, `WaitStep`, `WaitPipeline`, and `WaitPipelinesFinished` (a
`PipelineReport` with the step shape, repeated step starts, step and run disagreement, and
the `Report` of the project's runs) read and drive pipeline runs.

**Approvals and event waits** (`outbox_waits.go`): `AtApprovalDecision()`, `AtWaitCreation()`
and `AtWaitClosing(status)` are gate points held at commit, for writes inside a longer
transaction. `CreateWaitPipeline` builds a pipeline of one `wait_for_event` step,
`StartNotifyReceiver` serves its notify URL, `SendEvent` answers the wait, `ExpireWait` makes the
reaper time it out, and `ReadAnalytics` reads a ClickHouse server from `testutil.SetupTestClickHouse` that the stack's
processes were given.

**Kills** (`kills.go`)

- `RunKills(ctx, KillPlan) (KillStats, error)` SIGKILLs a random target every `MinGap` to
  `MaxGap` (100 ms to 1.5 s), restarts any target that exits within `RestartTimeout` (60 s), and
  returns after `Kills` kills with every target running. `KillStats` splits harness kills,
  kill point kills (`ByPoint`), and unexpected exits.
- In every kill loop an exit that no kill point and no signal of the harness caused is
  `Unexpected`, also while the loop waits for no exit of that process: between two blocks and
  before the final restarts. A test asserts `Unexpected` is zero.
- `RunScheduledKills(ctx, ScheduledKillPlan) (KillStats, error)` is `RunKills` without chance in
  the kill points. One target at a time is armed with one point at probability 1, in a fixed order
  (`Points` by process name, `BlockLen` kills per target in turn), and the target kills itself at
  its first run that reaches the point. A SIGKILL arms the first point of each block, and one
  SIGKILL at a random time hits an unarmed target after every `RandomEvery` point kills. Only the
  gaps and the victims are random, drawn from `Seed` (`SeedFromEnv`, `STRAIT_CRASH_SEED`), so a
  run repeats. Each point fires at least as often as the schedule holds, and a point no run
  reaches fails the loop after `PointTimeout`.
- `KillAll(ctx, procs)` and `KillsFromEnv(tb, def)` (`STRAIT_CRASH_KILLS`).

**Code-first workflows** (`workflow.go`, `workflow_trace.go`, `objects.go`)

- `StartWorkflowApp(ctx, codeVersion, ...WorkflowSpec)` serves workflows with the real client of the protocol
  (`internal/workflowclient`) on a port of its own and registers them at the API. `Trigger(ctx, slug, key, payload)`
  triggers a run (`Stack.TriggerWorkflow` by workflow id) and retries with its key. `Stop()` kills the app as a
  customer's process dies, `Restart(ctx)` serves again on the same port, and `Register(ctx)` registers again.
- Steps: `EffectStep`, `SlowStep`, `StepThen` (a hook after the effect, before the save) and `ResultStep` count each try
  by the step's key (`StepRuns`, `RunStepRuns`) and make the effect once per key (`Effects`, `RunEffects`), as a
  customer that dedupes by key does. `SleepStep` sleeps. `Calls()`, `CallsOf(run)` and `WaitCalls` are the calls
  the app received, with their claim, code version and idempotency key.
- `WorkflowJournal`, `WorkflowRunState` and `WaitWorkflowRun` read runs; `describeWorkflowRun` is for failures.
- `WatchWorkflows(t, shapes)` logs every committed move of a workflow run and every journal write in the database,
  with triggers in the schema `tracelog`, so the recording goes on across kills, and checks each run of the
  workflows in `shapes` against `specs/workflowcall` when the test ends (rule 3 of the TLA+ gate of P5). The model
  is written for the shape of the run: its steps in order and its one wait.
- `StartObjectStore(tb)` is a bucket that speaks the part of S3 the value store uses; `Env()` points processes at it.

**Chains** (`chain.go`): `CreateChain(ctx, name, steps)` creates one job and a pipeline of steps
that each depend on the one before, and `ChainStepRef(i)` names step i. Run alone, the calls of a
chain reach the endpoint in step order, so `Endpoint.Calls()` gives the handoffs.
`TestStepHandoffLatency` measures them with a poll that never comes in the test.

**Timers and clocks** (`timers.go`, the clock from `testutil/stack`): `TimerWakes(ctx)` reads every scheduled run with
its due time and wake on the database clock. `ClockBinary(tb)`, `NewClock(tb)`, `Clock.Set`,
`Clock.WaitApplied(ctx)`, and `Process.UseClock(binary, clock)` skew one process's wall clock.

**Outages and the fake worker** (`outage.go`, `postgres_failover.go`, `postgres_replica.go`,
`grpcworker.go`)

- `DatabaseOutage(ctx, down) (OutageStats, error)` and `ProxyPostgres(ctx)` with
  `PostgresProxy.Failover(outage)`, `Stats()`, and `Close()`: see the gotchas for when to use which.
  `PostgresProxy.Cut()` drops and refuses every connection until `Repoint(target)`, which sends all
  later connections to another server and serves none that was dialed to the old one.
- `StartOnPair(tb, Config, PairConfig{Async}) (*Stack, *PostgresPair)` is `Start` on a primary and a
  physical standby of its own, both in containers: the standby comes from `pg_basebackup -R` with a
  replication slot, and commits wait for it unless `Async`. `KillPrimary(ctx)` SIGKILLs the primary,
  `PromoteStandby(ctx)` promotes the standby and repoints `PostgresPair.Proxy`, and
  `StopStreaming(ctx)` leaves the standby behind.
- `GatewayProcesses(n)` (an `api`, an `engine` and n gateways), `InProcessGateways(n)` (n `all`
  processes that dispatch to their own streams), `CreateAPIKey`, and `StartWorkerClient(ctx, WorkerClientConfig)`: a
  fake worker over gRPC with `Hold`, `Release`, `DropAfterNextResult`, `DropConnection`, `Kill`,
  `Stop`, `Tasks()`, `WaitTasks`, `WaitStreams`, `Streams()`, and `Gateway()`. `WorkerClientConfig.Work` is
  how long it takes for a task. `Drain(ctx)` shuts it down as an SDK does, which waits for the gateway's
  confirmation, and connects it again. `Notices()`
  are the messages of servers that drain, and `StreamLog()` says when each stream began and ended, and with
  which code the server ended it.
- `NewPartition(ctx, target)` is a TCP proxy that carries nothing after `Stop(direction)` and closes no
  socket, until `Heal(direction)` delivers what waited. `PartitionPostgres(ctx, p)` restarts a process with
  one between it and Postgres. `Open()` counts the connections that nobody closed.
- `PostgresProxy` stops traffic by closing connections. `Roll` replaces processes as a deploy does.

**Singletons** (`singletons.go`)

- `ThreeEngines()` is one `api` and three `engine` processes; set `DB_MAX_CONNS` to 16 with it, or the
  shared Postgres runs out of connections.
- `ProxyEach(ctx, procs...) (*SessionOwners, error)` restarts each process behind a proxy of its own,
  which is how `WaitHolder(ctx, lockID, accept)` knows the process and the session that hold a lock.
  `SilenceSession(ctx, holder)` ends that session on the server without telling the process, so two
  processes lead until its ping times out. `Stack.Metric(ctx, p, name)` sums a metric of one process.

**Event outbox and relay** (`outbox_relay.go`): drives the processes that publish `event_outbox`.

- `RelayProcesses(env)` (`api`, `relay-a`, `relay-b`), `Stack.RelayLeader`, `RelayFence`,
  `ElectRelay(ctx, leader, followers...)`, `KillRelayLeader`, `WaitRelayTakeover` (bounded by
  `RelayFailoverBound`, 45 s), `TerminateBackend`, and `WaitBackendGone`.
- `HoldRelayAt(ctx, point)` stops a pass inside the database at `RelayAfterDeliveryRows(runID)`
  or `RelayBeforeMark()`, with `RelayGate.WaitHeld`, `Release`, and `Remove`.
  `FailRelayDelivery(ctx, runID)` makes one run's notification fail until repaired, and `RelayOwed` reads what
  the relay noted about it.
  `LockRelayFence` and `RelayStandIn.TakeOver` move the fence as a successor would, and
  `LogsStaleFenceBesides(p, known)` reads the log line of the relay that lost it.
- `NewRelayProject` or `RelayProjectFor` give a project with a webhook subscription and a
  notification channel: `Publish`, `Completed`, `Sinks`, and `WaitPublished` read what each sink
  holds. `WatchRuns` collects the live updates from Redis, and `StartStream` publishes at a
  steady rate. `ProxyRedis(ctx)` cuts the path to Redis, as `ProxyPostgres` does for Postgres.
- `HoldRelayAt(ctx, AtPipelineStatusWrite(status))` holds the write that moves a pipeline run,
  before it commits, and `ListenToPipelines` gives the stack project a webhook receiver and the
  live pipeline run updates (`pipeline_status.go`). Every process progresses pipelines, so a test
  that wants none of them alive at the commit kills them all.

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
channels), and `internal/workers/proto/workerv1` (the gRPC worker plane, for the fake worker),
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
  runs also shared one Redis database that each flushed when a stack stopped.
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
[testing.md](../../docs/testing.md#crash-tests). Default runs use the short lease; the
production-lease shard sets `STRAIT_CRASH_LEASE=production`. Scenario prefixes: `DUR`, `RUNS` for runs, `PIPE` for
pipelines, `EVT` for the outbox, and `TRIG` for schedules.

- `harness_test.go`, `kills_test.go`, `clock_overlay_test.go`: the harness itself and its unit tests.
- `scope_test.go`: every API operation, a job and a pipeline as the application role, with no
  statement left without a scope (DB-025).
- `p0_bar_test.go`, `p0_bar_pipeline_test.go`: job and pipeline kill mixes (DUR-001, DUR-004,
  DUR-005). Each first runs `sweepKillPoints` (`p0_sweep_test.go`), which arms one kill point of
  the run path at a time on one process and drives it until it fires, so every point is
  required, not left to the random kills.
- `p3_bar_test.go`: the job crash bar of P3 on `RunScheduledKills`: every kill point on the run
  path fires a known number of times, a run finishes only as D18 counts it (completed, or
  dead_letter with reason crash after its attempts), and the key is honored once and carried
  unchanged (DUR-001 to DUR-004).
- `runs_engine_kill_test.go`: three engines in all mode killed at every point on the run path
  (RUNS-272). `runs_crash_attempts_test.go`: a run that crashes on every attempt ends
  dead_letter with reason crash (DUR-061, RUNS-269). `dashboard_latency_test.go`: commit to live
  update p99 under steady writes (EVT-204, LOAD-008). `bar_inventory_test.go`: each P3 crash bar
  names a test that exists. `kill_schedule_test.go`: the schedule of `RunScheduledKills`.
- `gate_start_window_test.go`: runs held behind an open endpoint circuit. A run with the default
  start window expires, a run with a window of its own survives the outage and a probe lost to a
  kill (DISP-120). The job crash bars set `barStartWindow` for this reason.
- `kill_matrix_jobs_test.go`, `runners_test.go`, `signing_test.go`: the job kill matrix, the
  all-process kill (DUR-052), schedules missed during an outage (DUR-058), and the dispatch
  signature through the job cache. On three engines: one killed for good (DUR-051), each replaced in
  turn under load (DUR-053), and one added to two that are full (DUR-055).
- `singleton_failover_test.go`: three engines, and the holder of each singleton of
  `scheduler.Singletons` killed in turn with the shipped intervals, with the time to a new holder in
  the log (DUR-056); the schedule leader killed around a fire time (DUR-057, TRIG-034); and two
  schedule leaders across a fire time (TRIG-035).
- `run_batch_test.go`: kills before, during, and after the statements that move many runs: a
  batch of completions and the reaper's stale-run pass (DUR-018, RUNS-268).
- `kill_matrix_pipelines_test.go`: the pipeline kill matrix (DUR-029, DUR-031 to DUR-034).
- `schedules_crash_test.go`: the schedule leader killed inside a fire transaction with a second
  worker standing by, with several schedules on each job (TRIG-034) and one deleted before its time (TRIG-012).
- `trigger_record_crash_test.go`: the API killed as a trigger of a job, a pipeline and a workflow commits, with one
  entry in the Record that names who asked (REC-001), and the schedule leader killed while it starts the runs of
  workflow schedules that are due together (TRIG-034, REC-001).
- `pipelines_crash_test.go`: a kill inside a step transition and inside a timer batch (PIPE-194,
  PIPE-196), and between the upload of a large step value and the save of the step (PIPE-051).
- `undo_crash_test.go`: the undo of a pipeline run killed at each of its points and in the middle of an
  undo step (PIPE-164), and a step retry whose engine is killed while it waits (PIPE-101).
- `runs_trigger_test.go`, `runs_shared_txn_test.go`, `runs_zombie_test.go`: a run and its ready
  event under API kills (RUNS-018, RUNS-267), and a stalled claim holder's late writes (RUNS-274).
- `postgres_test.go`, `runs_key_sweep_test.go`: idempotency keys against retention and the sweeps,
  and a start key across a deploy (DUR-077, DUR-078, RUNS-035). A restarted worker makes one pass of
  every retention job, so these tests age rows and then restart the workers.
- `p0_timers_test.go`, `waits_test.go`, `clock_test.go`: timers, failover, stalls, and clocks
  (DUR-006 to DUR-011, DUR-088, DUR-089, DUR-092 to DUR-095). `clock_day_test.go`: engine processes
  a day ahead run no retention, budget, or cron action early (DUR-091, DUR-103).
- `replica_failover_test.go`: the primary killed under 50 runs a second and its standby promoted
  after 5 s: no acknowledged run lost, every singleton held again, and the downtime (DUR-435). The
  asynchronous variant only reports what it loses. The victim is Postgres, so no kill point is
  armed. The singletons come from `scheduler.Singletons`: one that passes less often than the
  bound only has to have its lock free for the next pass. `postgres_replica_test.go`: the proxy's repoint.
- `ticker_test.go`: the engine that runs the queue ticker killed three times under load, and a fourth
  time with its lock kept from the others for 8 s: no run is lost and starts are as fast (DUR-437, DUR-438).
- `clickhouse_export_test.go`: relays killed before, during and after an insert into a real ClickHouse, once each and
  again and again under load. Every run and timeline event is there once, in the rows and in the daily sums. Processes that start while
  ClickHouse is down export once it answers, with no restart (EVT-069).
- `outbox_relay_test.go`: relay and producer kills, a stalled relay, database and Redis outages,
  per run order, and write to dashboard latency (DUR-063 to DUR-067, EVT-039 to EVT-044,
  EVT-047 to EVT-049, EVT-051, EVT-056).
- `outbox_export_outage_test.go`: ClickHouse cut off for hours and the leading relay killed: the lag shows,
  nothing is deleted before it was exported, the catch-up goes in batches, and a relay that starts during the
  outage marks nothing exported (DUR-071, EVT-069).
- `pipeline_status_test.go`: what follows a pipeline run's status change when every process dies
  with the commit (PIPE-191).
- `parked_test.go`: a worker killed between freeing a concurrency slot and sending the next parked
  run, before and after the commit (DUR-062, RUNS-185). The test holds the job's park lock to stop
  the transaction there.
- `mode_smoke_test.go`: one process of each mode on one database, seen from outside: its health, readiness
  and metrics endpoints, the `strait health` command, and the refused `worker` mode (WRK-217, WRK-218); and an
  engine and a gateway stopped with a run in flight, and the exit code of a stop in every mode (WRK-219).
- `gateway_drain_test.go`: both gateways replaced twice under a steady load, and the same with two `all`
  processes (DUR-048, WRK-112); workers that shut down and start again under load (WRK-113); and calls that
  outlast the grace (WRK-110, WRK-119).
- `gateway_test.go`: one kill each at the steps of a task's way to its worker (WRK-076, WRK-124, WRK-128).
- `gateway_kills_test.go`: a run through three processes (E2E-003), and the gateway killed in rounds while
  its workers work (RUNS-273, WRK-115, WRK-116), before it takes a task (DUR-044) and after it stored an
  answer (DUR-442). `gateway_engine_kills_test.go`: the engine killed with the gateway, in both start orders
  (DUR-049), and alone (DUR-443). `gateway_partition_test.go`: a gateway cut off from its worker and the
  database while the worker connects to another (WRK-117). `gateway_worker_limit_test.go`: a gateway killed
  with more than half of the workers its API key may connect (WRK-115). `gateway_clock_test.go`: a gateway
  killed while its clock is an hour ahead (WRK-284). `gateway_failover_test.go`: the primary killed
  under worker runs on two gateways (DUR-444). What they check of every run is `checkWorkerRuns` in
  `gateway_rounds_test.go`: the ledgers of the fake workers against the rows.
- `partition_test.go`: the partition itself, and a gateway behind one (DUR-440).
- `drain_test.go`: a worker stopped with SIGTERM while it holds every slot of a job with
  `max_concurrency`, with the drain outlasting its calls and ending before them (RUNS-197).

## Changing it

A new kill point goes in `internal/crashpoint` (`Names()` and its README) and at its call site.
A change to the harness API updates this README and every crash test that uses it. New
environment the binary requires goes in `Stack.baseEnv`.
