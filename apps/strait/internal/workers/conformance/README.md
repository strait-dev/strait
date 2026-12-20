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
  it ignores the server's `drain`, because no session has it yet. `cancel_task` ends the context of the call,
  and the call runs on until its handler has returned.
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

## Testing

`go test ./internal/workers/conformance/` covers the scripts and the comparison without a server. With
`-tags integration` the sessions run against the binary, as one process and as an `api`, an `engine` and a
`gateway`, and the self test runs clients that break one rule
each. The scenario IDs are `PROTO-046` to `PROTO-048`, `PROTO-055` and `PROTO-056`.
