# conformance

Plays one scripted worker session against a running Strait and reports the first message that differs
from the script. It is how a client of the [worker protocol](../protocol/README.md) in any language is
tested: the worker connects to the runner, the runner passes every message on to the real gateway, and
compares it on the way. It also holds each message against the
[state table](../../../protocol/worker/v1/README.md) of the protocol. Only tests use it.

## Interface

- `Scripts(sessions, releases)`: the sessions of every version a server with that release list accepts.
  `Sessions()` are the ones in [sessions](sessions), one directory for each protocol version. A supported
  version with no sessions is an error.
- `Runner.Run(ctx, script, worker)`: creates a job, starts the worker, triggers a run, follows the messages
  and then reads the run and the worker from the REST API. The error is a `*DivergenceError` when the session left
  its script: the step, what it wants, what came, and the messages before.
- `Worker`: starts a worker for one `Session`. `ReferenceWorker` is the client of this package. For an SDK,
  it starts a process of the SDK with the address, the key and the names of the session.
- `Client`: the reference worker. It connects again only when `Reconnect` closes, not when its stream ends, and
  it ignores the server's `drain`, because no session has it yet. `WithBackoff` (and `BackoffWorker`) makes it connect
  again after an error: it waits what a quota refusal names in `retry_after_ms`, backs off with jitter after an error
  the protocol says to connect again after, and stops after any other. A new stream then starts afresh. `cancel_task` ends the context of the call,
  and the call runs on until its handler has returned.
- `Refuser`, `ReconnectRefusals`, `CheckReconnects`: a gateway that refuses every stream, the refusals of the
  reconnect session (a quota with `retry_after_ms`, four `UNAVAILABLE`, then `UPGRADE_REQUIRED`), and the check of
  the times a worker opened its streams: at least `retry_after_ms` after the quota, each later gap longer than the
  one before and not grown by one fixed factor (jitter), none under 50 ms, and no stream after the upgrade refusal.
- `Server`: the addresses, the project and the API key of the Strait under test. `Runner.HTTP` is the client for
  its REST API. The package builds none, so the caller decides which addresses it reaches.

## A session file

`job` holds fields of the job, `answers` what the handler returns for each attempt, `steps` the messages in
order, and `run` and `worker` what the REST API shows once the session has ended. A step is one message of
the `worker` or of the `server`, under its name in `worker.proto`, or the worker's `close` or `reconnect`.

- Fields have their names of the `.proto` file. A field that is unset or zero is absent, a 64-bit integer is a
  text, and a field that ends in `_json` is written as that JSON.
- `"{{name}}"` takes the value of the field at its first use and has to equal it at every later one. The runner
  sets `worker_id`, `queue`, `job_slug` and `protocol_version`. `"{{_}}"` takes any value.
- A question mark, as in `"{{name?}}"`, allows the field to be absent, unless an earlier message gave the name
  a value. So a worker has to return `claim_generation` from the moment a server sends it.
- A field of a worker that the step does not name is a divergence. A field of the server is not: a newer
  server may send it, and a worker ignores it.
- `repeats` marks a message that may come any number of times after the first step and has to come at least
  once at its place. A worker sends heartbeats on its own clock.

- After `reconnect` every step is on the new stream. What the former one still carries is not compared.

## What a worker has to do

Serve `Queue` as `WorkerID` with the protocol version of the session, beat every `HeartbeatEvery`, and end its
side of the stream when `Stop` closes, then read until the stream has ended: that says the server has stored its
last result. When `Drain` closes, the worker sends `drain` and goes on with the call it has. It does not end its
side before `drain_confirmed` has come. When `Reconnect` closes, the worker opens another stream, registers with
its running call in `in_flight_tasks`, answers it there, and drops the former stream once `connected` has come.
The payload of the run is `{"answers": [...]}`: attempt n returns the nth one, its `output` or its `error`, and
an error with `non_retryable` is sent as `FAILURE_REASON_NON_RETRYABLE`. `Handle` does that, and holds the
result back until the heartbeat of the script has arrived; an SDK in another process calls it over whatever
connects the two.

When `cancel_task` comes, the worker ends the context it gave to `Handle` for that call, reports the call as
running while `Handle` has not returned, and sends what it returns. `Handle` stands for code that does not stop
at once, so its answer comes to a closed call: the server refuses it with `ERROR_CODE_STALE_ASSIGNMENT`, which
needs nothing more from the worker. If its context does not end, `Handle` returns an error and the session fails.

## Invariants and gotchas

- A message is compared before it is passed on, so nothing it causes is seen before it.
- The runner uses only the gRPC address and the REST API. It does not import the server, so a change inside the
  gateway or the engine cannot break it without breaking a worker.
- A panic in the worker or in `Handle` is the error of the session, with its stack.
- The status that ends a stream the worker has closed is not compared.
- A new protocol version needs a directory here before the suite passes. Copy the sessions of the version
  before it and change what the version changed.
- The tests build the `strait` binary. The second protocol release they need is a `releases.json` put in place
  with `go build -overlay`.

## Testing an SDK

`TestSDK` (tag `integration`) runs the conformance app of an SDK against the real binary. It is skipped unless
`-app-dir` names the app. From a checkout of this repository, in a sandbox with Go, Docker and Bun, with the SDK
installed in its app (for `strait-ts`: `sh test/conformance-app/pack.sh`):

```sh
cd apps/strait
go test -tags integration -count=1 -timeout 90m ./internal/workers/conformance/ -run 'TestSDK$' -args \
  -app-dir /path/to/strait-ts/test/conformance-app -sdk @strait/ts -sdk-version 0.8.0 \
  -result /path/to/conformance-result.json
```

| Flag | Variable | What it is |
|---|---|---|
| `-app-dir` | `STRAIT_SDK_APP_DIR` | The app. Every command runs there. |
| `-app-cmd` | `STRAIT_SDK_APP_CMD` | The command, `bun main.ts` by default. The suite adds `start` or `register`. |
| `-sdk-tarball` | `STRAIT_SDK_TARBALL` | A tarball to install first, with `STRAIT_TS_TARBALL=<it> sh pack.sh` in the app. |
| `-sdk`, `-sdk-version` | `STRAIT_SDK_NAME`, `STRAIT_SDK_VERSION` | Written to the result. |
| `-result` | `STRAIT_SDK_RESULT` | Where the result goes. None is written without it. |
| `-strait-commit` | `STRAIT_COMMIT` | The commit for the result; `git rev-parse HEAD` by default. |

Each process of the app gets `STRAIT_CONFORMANCE_MODE` (`serve` or `worker`), `STRAIT_CODE_VERSION` (`v1` or `v2`),
`PORT` (a free port), `STRAIT_API_URL` (the API of the binary), `STRAIT_API_KEY` (a project-wide key of a project
of its own), `STRAIT_CONFORMANCE_URL` (`http://127.0.0.1:<PORT>/api/strait`), in serve mode
`STRAIT_SIGNING_SECRET`, in worker mode `STRAIT_WORKER_ADDR` (a recording proxy in front of the gateway), and in
the crash cases `STRAIT_CONFORMANCE_CRASH_AFTER=charge`. The app is ready when `/healthz` answers 200 and it printed
its ready line. The key is not bound to an environment: such a key may create a job only with its `environment_id`,
which `register` does not send.

The cases, each asserting the state the REST API shows:

- Serve mode, against the binary as one process and as an api, an engine and a gateway: `conformance-flow` and
  `conformance-flow-effect` on v1 (output, every journal row, the child runs of both invokes, and the cleanup run
  with its `cleanup release` row); the event wait ends when the suite sends `conformance.shipped:<orderId>`; a run of
  v1 held at its event ends on v1 after v2 is registered, and a new run takes `patched v2-shipping` and `ship-v2`;
  the crash at `charge` (exit 86, a new process ends the run, each step saved once); and four jobs (echo
  completes, decline fails `non_retryable` after one of three attempts, context saves its heartbeat, checkpoint and
  run data, slow ends at its 2 s timeout).
- Worker mode, in the same deployments: the same cases on workers with the rows `dispatch_mode: worker` the suite
  creates, every stream held against the state table of the protocol, and six transcripts (WRK-146): each runs a
  worker alone and compares its stream with a session script of `sessions/1.0` adapted to the app by `sdkSteps`
  (its jobs and workflows in the registration, its `credits`, the input and output of the job, the drain of a
  SIGTERM, and the heartbeat after a call that ends before the first one): `completed` with `conformance-echo`,
  `non_retryable` with `conformance-decline`, `retried` with `conformance-flaky`, and `drained`, `reconnected` and
  `canceled` with `conformance-slow`. For a reconnect the tap drops the worker's stream and keeps its own to the
  gateway until the next one is connected. `canceled` cancels the run over the REST API, and expects what the SDK
  does: it gives the call up, does not report it when it connects again, and sends no result.
- Worker mode against a server of 1.0 and 1.1 (SDK-154, WRK-025): the same cases, and the SDK gets and reports the
  upgrade notice. The workflow protocol has only 1.0 (Q4 of P8).
- The reconnect session (WRK-142) against `Refuser`, with no server.

The result is a `protocol.ConformanceResult`: `sdk`, `version`, `strait_commit`, `at`, `protocols` (the worker and
workflow protocol versions every case of that mode passed), `passed` (every case ran and passed), and `cases` (`release`,
`deployment`, `mode`, `name`, `passed`). Committed under `internal/workers/protocol/conformance`, it is what
`cmd/protocompat` needs before an SDK row of `releases.json` may stand.

## Testing

`go test ./internal/workers/conformance/` covers the scripts and the comparison without a server. With
`-tags integration` the sessions run against the binary, as one process and as an `api`, an `engine` and a
`gateway`, and the self test runs clients that break one rule
each. The scenario IDs are `PROTO-046` to `PROTO-048`, `PROTO-055` and `PROTO-056`. `TestWRK142ReferenceWorkerBacksOffAfterRefusals`
proves the reconnect check with the reference worker, and `TestWRK142CheckFailsAWorkerWithoutBackoff` shows it
fails workers without backoff, with no server.
