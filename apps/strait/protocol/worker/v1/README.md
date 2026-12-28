# Worker protocol, version 1

What Strait and a customer's worker say to each other on one gRPC stream, as tables and examples. There is no product
code here. [worker.proto](../../../proto/worker/v1/worker.proto) defines the messages and says what each field means.
The [module README](../../../internal/workers/README.md) says how the gateway keeps its side.

## Files

- `examples/`: whole streams, message by message. Every message of `worker.proto` is in at least one.
- `testdata/signed-calls.json`: [signed workflow calls](#signed-workflow-calls), and what a worker that requires a
  signature does with each. Every SDK runs them.
- [`../../shapes.json`](../../shapes.json): the shapes that this protocol shares with REST and with the
  [workflow protocol](../../workflow/v1/README.md).

## The states of a stream

A stream goes from one state to the next and never back. A worker that connects again starts a new stream.

| State | What it means |
|---|---|
| `connecting` | The stream is open and the server has not sent `connected`. |
| `registered` | The server has sent `connected`. The worker may get calls. |
| `draining` | The worker or the server shuts down. No new call follows, and the calls the worker has go on. |
| `closed` | The stream has ended, with a gRPC status. |

Either side may end the stream in every state. An end by the server with a status other than `OK` has an `ErrorDetail`
in its details, unless the server itself is broken.

### What a worker may send

| Message | connecting | registered | draining |
|---|---|---|---|
| `registration` | handle | ignore | ignore |
| `heartbeat` | close | handle | handle |
| `task_result` | close | handle | handle |
| `log_line` | close | handle | handle |
| `ack` | close | handle | handle |
| `credits` | close | handle | handle |
| `token_refresh` | close | handle | handle |
| `drain` | close | handle | handle |
| `tool_catalog` | close | ignore | ignore |
| `step_save` | close | handle | handle |
| any other | close | refuse | refuse |

- **handle**: the server acts on it.
- **ignore**: the server drops it and changes nothing. A later server may act on it.
- **refuse**: the server drops it and answers with an `error` that has `ERROR_CODE_INVALID_MESSAGE`. The fifth refusal in
  one minute ends the stream. A message with a bad field is refused in the same way, in every state.
- **close**: the server ends the stream with `ERROR_CODE_INVALID_MESSAGE`.

While the stream is `connecting`, the server reads one message. What a worker sends right after its registration waits
and is read once the stream is `registered`. The examples send nothing before `connected` arrives, which also works with
an older server. Nobody reads a message that arrives after the stream is `closed`.

### What the server may send

| Message | connecting | registered | draining | The stream is then |
|---|---|---|---|---|
| `task_assignment` | no | yes | no | as before |
| `cancel_task` | no | yes | yes | as before |
| `ack` | yes | no | no | as before |
| `connected` | yes | no | no | registered |
| `connection_token` | no | yes | yes | as before |
| `drain` | no | yes | yes | draining |
| `error` | no | yes | yes | as before |
| `drain_confirmed` | no | yes | yes | draining |
| `step_save_reply` | no | yes | yes | as before |

A worker ignores a message it does not know. An assignment that was on its way when the worker sent `drain` arrives
before `drain_confirmed`.

## Signed workflow calls

A worker that holds a signing secret sets `reads_signed_calls`. When the scope of its API key has a secret in Strait,
the server sends each workflow call as a `signed_call`. The worker then, in this order:

1. Computes `v1=` and the lower case hex HMAC-SHA256 of `timestamp + "." + run_id + "." + body`, with the `run_id` beside the signed
   call and the bytes of `body` as they came, for each secret it holds. The key is the UTF-8 bytes of the whole secret as Strait showed it, with
   its `whsec_`. It compares each result with `signature` and
   `previous_signature` in constant time. One match is enough, else the answer is `invalid_signature`.
2. Refuses a `timestamp` more than 300 seconds from its own clock: `stale_signature`.
3. Decodes `body` as a `TaskAssignment`. Its `run_kind` is `RUN_KIND_WORKFLOW` and its `run_id` the one that was signed,
   else the answer is `invalid_call`. The check of the kind keeps a signed job from being read as a call.
4. Refuses a pair of `run_id` and `claim_generation` that it has run in the last 10 minutes: `duplicate_call`. It keeps a pair for
   at least 601 seconds, because a call signed 300 seconds ahead is valid for that long. The memory is one of the process: after a
   restart, or in another worker with the same secret, the same call is taken again until its timestamp is too old.
5. Runs the call of the body, and nothing that stands beside it.

To refuse a call is to answer it with a `task_result` that names it by the ids beside the body: `status` is `failed`,
`failure_reason` is `FAILURE_REASON_JOB_ERROR`, `error_message` starts with the reason above, and there is no
`workflow_outcome`. Strait takes it as a call that failed and tries again. No code of the customer runs.

A call that comes without `signed_call` is not signed, and a worker that holds a secret refuses it: `unsigned`. The server
does not say why it did not sign, and the worker must not take a word of the stream for it: who can change a call can change that word too. Saved steps and
their replies, cancels, pages of the journal and large values are not signed.

## How to read the examples

Each file is one stream: a `title` and an `exchange`. An entry has who sent it (`from`: `worker` or `strait`), a `note` for
a person, and one of these:

- `message`: the message in the JSON form of protobuf, with the field names of the `.proto` file. A field that ends in
  `_json` holds the JSON value itself, where the JSON form of protobuf has its bytes in base64. Other bytes are in
  base64. `refused` beside it names the field for which the server refuses the message.
- `end`: the end of the stream, with the gRPC `status`, and the `error` from its details.

Ids, tokens and hashes are made up. A client can play the worker's side of a file against a fake server, and the other
way around.

## Words shared with REST

`shapes.json` lists each shape with its fields in the words of REST, and how a protocol spells a field in another way. The
differences of this protocol are older than the rule and stay for version 1:

| REST | Here |
|---|---|
| `status` of a step and of the run it started | `state` |
| `key` and `size` of a value reference | `uri` and `size_bytes` |
| `data` of a typed error, `result` of a step | `data_json`, `result_json` |
| an error code such as `auth_failed` | `ERROR_CODE_AUTH_FAILED` |
| `sha256` in lower case hex | 32 bytes |

A new field has the name of REST: snake_case, `_ms` for a measured time, `_at` for a point in time, `<kind>_id` for a
reference, and `status` for where a thing is in its life.

## Testing

From `apps/strait`: `go test ./internal/workers/ -run 'PROTO044|PROTO045'`. The tests parse each example with the
generated code, hold it against the checks of the gateway and the two tables, and compare the tables here with the one
the gateway reads (`internal/workers/protocol/states.go`). A failure prints the table as it must be. The conformance
suite (`internal/workers/conformance`) holds the messages of a real server against the same table.

A change that an older worker or server cannot follow needs a new version, with a directory of its own.
