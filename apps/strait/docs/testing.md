# Testing

How to pick a test layer, how to name a test that proves a scenario, and how the crash
harness runs in CI. The commands every change runs are in section 7 of `AGENTS.md`; the crash
harness API is in [internal/crash/README.md](../internal/crash/README.md).

## Pick a layer

Pick the lowest layer that can show the failure. Each layer up costs more time and more
moving parts, and the higher layers run less often in CI.

| Layer | Proves | Build tag and command (from `apps/strait`) | CI |
|---|---|---|---|
| unit | logic with no Postgres or Redis | none: `go test ./...` | Test, every push |
| fuzz | parsers and validators under hostile input | none: `Fuzz*` targets | seeds only, with unit |
| integration | SQL, locks, the queue, pub/sub on real Postgres 18 and Redis 8 | `integration`: `go test -tags integration ./...` | Test, every push; race nightly |
| crash | no run lost, stuck, or repeated when a process dies | `crash`: `go test -tags crash ./internal/crash/...` | Crash, see below |
| e2e | a flow across the API server, queue, and worker in one process | `integration`: `./internal/e2e/...` | Test, `e2e` shard |
| load | throughput, latency, and soak limits | `loadtest`, see below | Load Tests, manual |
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
- **Fuzz.** A `Fuzz*` target's seed corpus (`f.Add` and `testdata/fuzz`) runs as part of
  `go test ./...`. CI never searches for new inputs; to search, run one target at a time:
  `go test -fuzz=FuzzName -run='^$' ./internal/<module>`. Commit a failing input it finds
  under `testdata/fuzz` so the seed run keeps it.

## Integration tests

A file with `//go:build integration` runs only with the tag; a file without it runs in the
unit pass and must not need Docker. `internal/testutil` shares one Postgres and one Redis
container across tests and hands each caller its own database cloned from a migrated
template, so tests stay isolated without paying for a container or migrations each time.

Environment the helpers read:

| Variable | Effect |
|---|---|
| `STRAIT_TEST_PERSIST_CONTAINERS=1` | keep the shared containers between runs (turns Ryuk off) |
| `STRAIT_TEST_FRESH_CONTAINER=1` | one container per setup call, the slow path |
| `STRAIT_TEST_DB_MAX_CONNS` | pool size per test database; CI uses 4 |
| `STRAIT_TEST_TIMING=1` | log how long each setup step took |

Gotchas:

- CI runs integration in shards (`.github/workflows/test.yml`) with `-p 2` and
  `GOMAXPROCS=2`. A test that passes alone and fails there usually shares a project,
  job slug, or Redis key with another test: give each test its own names.
- Persisted containers are named `strait-test-*`. After a crashed run,
  `docker ps -aq --filter 'name=strait-test-' | xargs -r docker rm -f` clears them.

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

## Crash tests

The crash harness starts the real `strait` binary as separate processes, kills them with
SIGKILL at kill points and at random times, restarts them, and checks the result from the
database. Read [internal/crash/README.md](../internal/crash/README.md) for its API, and
[internal/crashpoint/README.md](../internal/crashpoint/README.md) to add a kill point.

Write a crash test when the claim is about a process dying: a claimed run whose worker dies,
a completion write that never commits, a retry scheduled by a process that is gone. The
shape is always the same: `Start` a stack, create a job, start a load, kill (`RunKills` or
`KillAll`), stop the load, `WaitFinished`, and assert on the `Report` in subtests named by
scenario ID. `TestP0BarJobKills` in `p0_bar_test.go` is the reference.

Kill count: `STRAIT_CRASH_KILLS` sets how many kills `RunKills` runs; a test reads it with
`KillsFromEnv` and falls back to 100. Tests with a fixed number of kills (such as
`TestAllEngineProcessesKilled`) ignore it.

### In CI

`.github/workflows/crash.yml` runs `internal/crash` in parallel shards, one job each, picked
by test name (`-run` and `-skip` in the matrix). The `rest` shard skips every name the other
shards run, so a new crash test runs there with no workflow change; give it a shard when it
is slow. Known failures (`knownFailure`) skip on pull requests and run strict on every other
trigger (`STRAIT_CRASH_STRICT=1`), so `v2` stays red until their bugs are fixed.

| Trigger | Kills | Job timeout |
|---|---|---|
| Pull request touching the engine, `cmd/strait`, `api`, `config`, `domain`, `crash`, `crashpoint`, or `migrations` | 100 | 45 min per shard |
| Push to `v2` on the same paths | 1,000 | 120 min per shard |
| Nightly at 05:00 UTC, and manual runs | 1,000 | 120 min per shard |

Scheduled and manual runs only fire from the default branch, which is why pushes to `v2`
carry the 1,000 kill run until this workflow reaches it.

Gotchas:

- The tests in one shard run in one test binary, one after another. A pull request shard
  has a 40 minute `go test` timeout on a 4 vCPU runner: a slow new test gets its own shard,
  or sits behind `KillsFromEnv` with a lower count.
- A failed test prints the last 200 log lines of every process; the job also uploads the
  full log as `crash-test-log-<shard>`. Rerun locally with the same `STRAIT_CRASH_KILLS` first:
  kills are random, so a failure at 1,000 may need several runs at 100 to show.
- `STRAIT_CRASH_BINARY=/path/to/strait` skips the build when iterating on a test. The
  binary must be built with `-tags crash`, or kill points never fire and the "no kill point
  fired" check fails.
- Recovery after a long kill loop can take minutes because each killed attempt backs off;
  the tests allow 3 minutes after the last kill.

## Load tests

Three places hold load tests today, each with its own harness:

- `internal/loadtest` (`-tags loadtest`): ramps, ceilings, chaos, and endurance against a
  running server. Start it with `make loadtest-server`, then a `make loadtest-*` target; see
  [internal/loadtest/README.md](../internal/loadtest/README.md).
- `test/loadtest` (`-tags "loadtest,integration"`): Vegeta HTTP load per API area against an
  in-process server on the integration containers.
- `internal/e2e` `TestLoad*` tests (`-tags integration`): volume tests of the queue, store,
  and pipelines, sized by `LOADTEST_VOLUME_TIER`.

All three run from `.github/workflows/loadtest.yml`, by hand only. Their numbers describe
the machine they ran on: compare a change against a run on the same runner type, never
against a number in a doc.

## Benchmarks

`Benchmark*` functions sit next to the code they measure. Compare before and after with
`-count` of at least 5 and `benchstat`; one run is noise. The Benchmarks workflow runs them
by hand only.
