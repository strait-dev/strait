# protocol

The rules of the worker protocol that the `.proto` file cannot say: which versions a server supports, how large
each part of a message may be, what a worker may state, which message may come when, and what each error code asks of a worker. Apart from
the `TokenKeeper` of a worker it holds no state, and it does no input or output.

## Interface

- `Current()`: the protocol releases and the SDK releases that speak them, from `releases.json`.
  `Releases.Support(version)` says what a server answers to a worker of that version: it accepts the
  current release and the one before it.
- `ParseVersion`: reads `major.minor`. `ErrMalformedVersion` for anything else.
- `CheckCredits`, `CheckSavedResults`, `CheckToolCatalog`: the rules of one message.
  Each returns a `FieldError`, which names the field and never its value.
- `ResultFailureReason`: what the status and the reason of an answer mean for the run. It refuses nothing: a
  reason it does not know is a job error.
- `OnWorkerMessage(state, message)`, `OnServerMessage(state, message)`, `MayAssign(state)`: the one state table of a
  stream (`states.go`): what the gateway does with each message of a worker while the stream is `connecting`,
  `registered`, `draining` or `closed`, which messages the server may send, and which of them change the state.
  `WorkerMessageRules` and `ServerMessageRules` return its rows.
- `TokenKeeper`: the worker's side of the connection token, for the workers written in Go in this repository.
  It says when to send `token_refresh`.
- `Errors()`: every error code with its gRPC status and what the worker does. `Status(detail)` is the status
  that closes a stream with that detail.
- The limits are the constants of `limits.go`.
- `ConformanceResult`, `ParseConformanceResult`, `CheckSDKResults(list, dir)`: the result file the SDK conformance
  suite writes, and the check that every SDK row of a release list has a passing one in `dir`. The committed
  results are in [`conformance`](conformance), one file for each SDK release, named `<sdk>-<version>.json`.

## Invariants and gotchas

- The worker plane uses the message sizes, the output limit, `MaxCredits`, the release list, the failure reasons
  and the error codes. It checks credits, and does not check saved results or tools yet.
- The gateway asks the state table and holds no copy. The [written spec](../../../protocol/worker/v1/README.md) shows
  the same table, and a test of `internal/workers` fails when the two differ. A message that is in the `.proto` file and
  not in the table fails too.
- Only a `task_result` and a `registration` may be as large as `MaxReceivedMessageBytes`, because they carry
  outputs. The gateway holds every other message to `MaxWorkerMessageBytes`.
- A tool's input schema comes from a customer, so compiling it never follows a reference out of the schema: no
  file is read and no address is called. The nesting limit bounds the recursion of the compiler.
- `releases.json` is checked when the process starts: a malformed list panics.
- An SDK gets a row in `releases.json` when its release states a protocol version and its result of the
  conformance suite is committed in `conformance/`. `cmd/protocompat` refuses a row without one.
- A new error code needs a line in `errors.go`, and a test fails without it.

## Testing

Unit and fuzz tests with the scenario ID prefix `PROTO`. `testdata/protocol` in the module root holds
the messages of each release in JSON and binary form, which the current code must read, and the released
protocol as `baseline.binpb`, which `buf breaking` compares the `.proto` files with. That test skips when buf is
not installed; the static job of CI runs it.

## Releasing a protocol version

1. Add the version to `releases.json`, and the JSON fixtures of its messages under `testdata/protocol/<version>/`.
   Keep those of the version before it.
2. Add the sessions of the version to `../conformance/sessions/<version>/`. The conformance suite fails for a
   supported version that has none.
3. Run `make proto-release` from `apps/strait`. It records the new baseline, writes the binary fixtures that are
   missing and updates the tables of the two reference pages.

Run it only to release: a new baseline forgets what an earlier change broke. For a change that keeps the version,
`make proto` is enough, and `go run ./cmd/protocompat` writes the tables and the fixtures of a new message.
