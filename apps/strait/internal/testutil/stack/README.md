# stack

Runs the real `strait` binary for a test: Postgres and Redis from the shared `testutil` containers, an empty
database the binary migrates itself, and one or more processes in `api`, `engine`, `gateway` or `all` mode,
connected as the application role. The crash harness (`internal/crash`) kills and restarts these processes; the
end-to-end journeys (`internal/e2e/journey`) drive one `all` process through its REST API. Everything except
`doc.go` builds only with `-tags integration` or `-tags crash`, so the package compiles in both layers and
neither starts a container in a plain `go test ./...`.

## Interface

- `Start(tb, Config) *Stack` creates the database, migrates it as the owner with the binary under test, grants
  the application role, starts a fake customer `Endpoint`, and starts `Config.Processes` (default
  `DefaultProcesses()`). The first process starts alone and the rest together. `Stop` runs on `tb.Cleanup`.
  - `Config.Name` names the containers' namespace, the database and the project (`stack` when empty). The crash
    harness passes `crash` and the journeys `journey`.
  - `Config.Transport` is the HTTP transport of the stack's client. A caller that reads public ids passes
    `publicidtest.Transport{}`, which this package may not import.
  - `Config.Postgres` runs the stack on a server of the caller's own, such as a primary and replica pair.
- `Stack`: `ProjectID()`, `DB` (an owner pool for checks), `Process(name)`, `Processes()`, `APIProcess()`,
  `Endpoint`, `Endpoints()`, `AddCloser(fn)` (run by `Stop` before the dependencies go), `Dependencies()`,
  `HTTPClient()`, `InternalSecret()`, `DatabaseName()`, `DatabaseURL()`, `AppDatabaseURL()`,
  `RefusedStatements()`.
- Requests: `Request(ctx, method, path, header, body)` returns a `Response` whatever its status, with the
  internal secret and `X-Project-Id` unless the header has an Authorization. `Post`, `PostAs` (adds
  `X-Actor-Id`) and `PostWithHeader` decode a 2xx answer and turn any other into an error. `ErrNoAPI` when no
  process serves the API.
- `Process`: `Start`, `Restart`, `Kill`, `TryKill`, `Terminate`, `Pause`, `Resume`, `Signal`, `Running`,
  `Exited`, `ExitCode`, `LogTail`, `SetEnv`, `UnsetEnv`, `UseClock`, `BaseURL`, `Spec`, `BaseEnv`,
  `BinaryPath`, `ReadyWait`, `ResidentBytes`. Its HTTP port survives a restart.
- `Binary(tb)` builds `strait/cmd/strait` with `-tags crash` once per test binary, or takes
  `STRAIT_CRASH_BINARY`. `RemoveBuiltBinaries` is for `TestMain`.
- `Endpoint` (`EndpointConfig{Dedupe, FailRate, FailAttempts, MaxLatency}`) records each `Call` in a `CallLog`
  and can hold calls with a `Holder`. `KeyHeader` and `IdempotencyHeader` name the headers it reads.
- `ClockBinary(tb)`, `NewClock(tb)`, `Clock.Set`, `Clock.WaitApplied` and `Process.UseClock` move one
  process's wall clock with a `go build -overlay` of `time.Now`.
- `Goroutines`, `Raise` and `Describe`: the goroutines of a helper, and a panic in one raised in the test.

## Invariants and gotchas

- Preparing a database changes roles, which every database of the Postgres cluster shares, so two stacks at once
  fail with "tuple concurrently updated". Preparation runs under one advisory lock taken in the cluster's
  `postgres` database; an advisory lock holds only within one database.
- The processes connect as `strait_app` with an unscoped access tripwire armed; `Stop` fails the test when a
  statement reached a tenant table with no scope.
- The clock overlay moves the process clock only. What reads `statement_timestamp()` (cron fires, a delayed run,
  a TTL, the webhook retry delay) follows the database clock, and the webhook circuit breaker reads monotonic
  time, so neither moves with it.
- Kill points are compiled in because the binary is built with `-tags crash`, and are inert until
  `STRAIT_CRASHPOINTS` arms them. The journeys never arm one.
- Signals go to the process group, so the package is Unix only.

## Testing

`helpers_internal_test.go` checks that `Stop` goes on past a closer that panics and that a log line too long for
the scanner is reported. The crash tests (`go test -tags crash ./internal/crash/...`) and the journeys
(`go test -tags integration ./internal/e2e/journey/...`) exercise the rest.
