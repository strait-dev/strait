# crash

The crash harness. It runs the real `strait` binary (API, worker, or `all` mode) against
Postgres and Redis from testcontainers, kills its processes with SIGKILL at named kill points
and at random times, restarts them, and checks from the database that no run is lost, stuck,
or repeated beyond its idempotency key. Only crash tests call it; no product code imports it.

## Interface

Everything except `doc.go` builds only with `-tags crash`.

**Stack** (`stack.go`)

- `Start(tb, Config) *Stack` brings up Postgres and Redis (the shared `testutil`
  containers), an empty database for this stack, a fake Sequin, a fake customer endpoint,
  and the processes in `Config.Processes` (default `DefaultProcesses()`: `api`,
  `worker-1`, `worker-2`). The first process migrates the database alone, then the rest
  start together. `Stop` runs on `tb.Cleanup` and logs each process's last 200 lines when
  the test failed.
- `Config.Env` adds environment to every process; `ProcessSpec.Env` to one.
- `Stack.Process(name)`, `Stack.Processes()`, `Stack.ProjectID()`, `Stack.DB` (a pool on the
  stack database), `Stack.Endpoint`.
- `Binary(tb)` builds `strait/cmd/strait` with `-tags crash` once per test binary, or uses
  `STRAIT_CRASH_BINARY` when set.

**Process** (`process.go`): one strait process; its HTTP port survives restarts.

- `Start(ctx)` waits until ready: an API process answers `/health`, a worker logged
  `executor started`, an `all` process needs both.
- `Kill()` (SIGKILL, waits for exit), `Terminate(ctx)` (SIGTERM, SIGKILL when ctx ends),
  `Pause()` and `Resume()` (SIGSTOP and SIGCONT), `Restart(ctx)`.
- `Running()`, `Exited()`, `SelfKilled()` (the last exit was a kill point),
  `CrashpointHits()`, `Starts()`, `LogTail()`, `SetEnv(key, value)` (from the next start).

**Runs and load** (`client.go`, `load.go`)

- `Stack.CreateJob(ctx, JobSpec)` creates an HTTP job on the fake endpoint, 10 attempts and
  a fixed 1 s retry delay by default.
- `Stack.TriggerRun(ctx, jobID, key)` sends `Idempotency-Key: key` and the key in the
  payload, and retries with the same key across API restarts until ctx ends.
- `Stack.StartLoad(ctx, LoadConfig)` triggers runs at a steady rate (20 per second by
  default); `Load.Stop()` returns accepted keys with run IDs and keys that never got one.

**Fake endpoint** (`endpoint.go`): `EndpointConfig{Dedupe, FailRate, MaxLatency}`.
`Endpoint.Calls()` is the ledger of every call with its key and attempt;
`Endpoint.Effects()` counts effects per key. With `Dedupe` the first successful call per key
is the effect and repeats replay it.

**Kills** (`kills.go`)

- `RunKills(ctx, KillPlan) (KillStats, error)` SIGKILLs a random target every 100 ms to
  1.5 s, restarts any target that exits (killed by the loop or at a kill point), and returns
  when `KillPlan.Kills` kills happened and every target runs again. `KillStats` splits
  harness kills, kill point kills (per point), and unexpected exits.
- `KillAll(ctx, procs)` SIGKILLs every process before it waits for any, then restarts all.
- `KillsFromEnv(tb, def)` reads `STRAIT_CRASH_KILLS`.

**Invariants** (`invariants.go`)

- `Stack.WaitFinished(ctx, accepted, timeout) (Report, error)` polls until every run of the
  project is terminal, then checks. `Report.Problems()` is empty when no accepted run is
  missing, every run row is terminal, no trigger key made two runs, every completed run has
  an effect at the endpoint, no key has two effects, and no effect matches an unknown run.
- `Stack.Runs(ctx)` reads every run row with its state, attempt, and trigger key.

**Timers, stalls, and clocks** (`timers.go`, `clock.go`)

- `Stack.CreateTimerJob(ctx, TimerJobSpec)` creates an HTTP job on any endpoint URL. Job runs
  retry on the engine's default policy (1 s doubling with 20 % jitter): today's worker ignores
  a job's `retry_strategy` and `retry_delays_secs`.
- `Stack.ScheduleRuns(ctx, jobID, due)` triggers one delayed run per key at its due time, 400
  per second with 8 in flight, each with its key as the idempotency key. It uses the single
  trigger route: the bulk route answered 500 for delayed items on a fresh stack. More in flight
  turns into 429 "trigger admission busy" (each trigger locks its project row), and a faster
  rate drains the project enqueue token bucket (1,000 burst, 500 per second): a throttled
  trigger answers 429 and leaves its idempotency key locked for over a minute.
- `Stack.TimerWakes(ctx)` reads every delayed run with its due time, its first promotion to
  `queued` (the wake), the count of promotions and `delayed_due` ready events, and its claim
  time, all on the database clock. `TimerWake.Late()` is wake minus due.
- `Percentile(ds, p)` is the nearest-rank percentile the timing tests report.
- `NewTimerEndpoint(tb, TimerEndpointConfig{FailAttempts})` is a second fake endpoint that
  records when each call arrives (`Arrivals`, `WaitArrivals`), holds calls in flight
  (`Hold`, `HoldFrom(attempt)`, `Release`), and answers 500 to attempts up to `FailAttempts`.
  A held call of a killed process ends with `Status` 0. Holding is how the failover and stall
  tests make one process own a known set of runs.
- `ClockBinary(tb)` builds the strait binary with `time.Now` patched through
  `go build -overlay` to add the offset in the file named by `STRAIT_CRASH_CLOCK_FILE`. Only the
  wall clock moves; monotonic time stays real, as when an operating system steps its clock. Go
  reads the clock through the vDSO, so libfaketime cannot do this. The build runs once per test
  binary and takes about a minute on 4 vCPU.
- `NewClock(tb)`, `Clock.Set(offset)`, `Clock.Offset()`: one process's offset file. A running
  process picks a new offset up within 50 ms, so `Set` both skews and steps a clock.
- `Process.UseClock(binary, clock)` starts the process from the clock binary with that clock,
  from its next start.

Gotchas: the first enqueue of a new project can lose a race to create its PgQue queue
(`queue_name_uq`); `TriggerRun` and `ScheduleRuns` retry with the same key, so they absorb it.
A held call of a paused process is answered into its socket, so the process acts on the answer
late, after SIGCONT.

## Hides

How the binary is built and configured: the environment (short heartbeat and stale
timings, private endpoints allowed, gRPC off, rate limits off), free port choice, the fake
Sequin, process groups, and log scanning for readiness and kill point hits.

## Seams

- Kill points: `internal/crashpoint`. Real seam with two adapters chosen at build time: a
  no-op in normal builds and a self-SIGKILL with `-tags crash`.
- Customer endpoint: the fake `Endpoint` is the only adapter (hypothetical seam; a worker
  over gRPC is the second target, off by default with `GRPC_ENABLED=false`).

## Edges

Calls `internal/testutil` (shared Postgres and Redis containers), `internal/crashpoint`
(point names and the hit marker), and `internal/domain` (run states). Talks to the binary
only through its HTTP API, its environment, signals, and its logs. Nothing imports it.

## Data

Owns no table. Each stack creates and drops its own database and reads `job_runs` joined
with the `job_run_read_state` view for the project it created.

## How it works

1. `Start` creates the database and starts the processes with the harness environment.
2. A test creates a job and starts a load, or triggers runs itself.
3. `RunKills` or `KillAll` kills processes; workers armed with `STRAIT_CRASHPOINTS` also die
   at kill points on the run path. Every dead process restarts.
4. The load stops; `WaitFinished` waits up to the recovery bound and returns the `Report`.

## Invariants and gotchas

- The database is the source of truth. A run counts as created when its row exists, even
  when the trigger response was lost to a kill.
- Today's engine sends no separate key header to the endpoint: the run ID (`X-Run-ID`) is
  the key every attempt of a run carries, so the ledger keys on it.
- Stale timings: `HEARTBEAT_INTERVAL=1s`, `STALE_THRESHOLD=4s`, `REAPER_INTERVAL=1s`. The
  config validator requires `STALE_THRESHOLD >= 3 x HEARTBEAT_INTERVAL`.
- A run killed many times retries with the reaper's stale backoff (1 s doubling), so
  recovery after a long kill loop can take minutes; the tests allow 3 minutes.
- `RunKills` polls in the caller's goroutine; the only goroutines the harness starts are the
  log readers and exit waiter per process and the load's bounded trigger pool.
- Signals go to the process group, so SIGSTOP and SIGKILL reach the whole process.
- Unix only: the harness and crash builds use `syscall.Kill`.

## Testing

- `TestHarness` proves the harness: runs finish without kills, one effect per key, and each
  signal does what it says.
- `TestP0BarJobKills` is the P0 bar for job runs (DUR-001, DUR-004);
  `TestAllEngineProcessesKilled` covers DUR-052. Scenario prefix: `DUR`.
- `p0_timers_test.go` holds the timer, failover, 3-day wait, and stall bars (DUR-006, DUR-007,
  DUR-009, DUR-010, DUR-011); `waits_test.go` the timer fire-once and failover rows (DUR-088,
  DUR-089); `clock_test.go` the clock rows (DUR-092 to DUR-095). Bars today's engine misses are
  listed in `knownMisses` with the measured number and log a finding instead of failing.
- Run: `go test -tags crash ./internal/crash/...`. `STRAIT_CRASH_KILLS` sets the kill count:
  100 when unset (pull requests), 1,000 nightly.

## Changing it

A new kill point goes in `internal/crashpoint` (`Names()` and its README) and at its call
site. A change to the harness API updates this README and every crash test that uses it.
New environment the binary requires goes in `Stack.baseEnv`.
