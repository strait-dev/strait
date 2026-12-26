# Workflow protocol, version 1

What Strait and a customer's code say to each other about a run of a code-first workflow, as files that a
program in any language can read. There is no product code here. The stream carries the same fields in the
messages of [worker.proto](../../../proto/worker/v1/worker.proto).

## Files

- `schemas/`: one JSON Schema (draft 2020-12) for each HTTP message. `definitions.json` holds the shared parts.
  A reader ignores a field it does not know, so the schemas accept unknown fields.
- `testdata/vectors/step-keys.json`: the bytes that are hashed for a step, the key, and the branch paths.
- `testdata/vectors/signatures.json`: signed calls and what `serve()` answers, with the edges of the time window and a
  rotation of the secret, and in `describe_cases` the describe calls (see below). The secrets exist only there.
- `testdata/vectors/messages.json`: messages that a schema accepts or refuses.
- `testdata/vectors/replay.json`: what one walk of the code over a journal finds.
- `testdata/vectors/flows.json`: whole calls of `serve()`, one for each rule of a client: every step type, the
  answers to a save, the budget, a pause, pages of a journal, large values and cleanup calls. See below.
- `testdata/examples/`: whole exchanges, message by message.
- [`../../shapes.json`](../../shapes.json): the shapes that this protocol shares with REST and with the
  [worker protocol](../../worker/v1/README.md).
- `limits.json`: every limit. `errors.json`: every error code, refusal and error type.

## Rules of the JSON form

- Fields have the names of the `.proto` file. A field `x_json` of the stream is the JSON value `x` here.
- An `int64` is a number and never above 2^53 - 1. A time is RFC 3339 in UTC with milliseconds. A SHA-256 is
  lower case hex.
- A `value_ref` has `key`, `size` and `sha256`. On the stream they are `uri`, `size_bytes` and `sha256`.
- A result that is absent means that there is none. It is not the same as `null`.

## The describe call

When a person syncs an endpoint (`POST /v2/endpoints/sync`), Strait asks `serve()` what it runs with a describe call.
It is a call like the others, with no run behind it:

- `POST <endpoint url>`, through the SSRF guard, with `X-Strait-Call: describe`, a fresh `X-Run-Id` of the form
  `dsc_<ulid>`, `X-Strait-Timestamp`, and `X-Strait-Signature` over `ts.run_id.body` with the signing secret of the
  endpoint, as for every call. The body is `{"type":"describe"}`. No run token, deadline or idempotency key.
- `serve()` checks the signature first: an unsigned or wrongly signed describe call is refused `401` like any call.
  Then the kind: `X-Strait-Call` is not signed and the run id is, so a describe call whose run id does not start with
  `dsc_` is refused `400` `invalid_call`, and so is any other call whose run id does. Strait sends `dsc_` ids only on
  describe calls. A body that is not `{"type":"describe"}` is `400` `invalid_call` too. No customer code runs.
- The answer is `200` with
  `{"protocol":"1.0","sdk":"@strait/ts@<version>","code_version":"...","url":<per-build url or null>,"workflows":[...],"jobs":[...]}`.
  `workflows` has the shape of the workflows of `register-request.json`, and may add `result_schema`. Each job is
  `{"slug","input_schema","result_schema"}`, a schema it does not have being `null`. `url` is the address of this one
  build when its host gives one (the per-build URL), else `null`.
- A job may add the settings its code sets, each there only when it is set: `max_attempts`, `retry_policy`,
  `timeout_secs`, `run_timeout_secs`, `run_ttl_secs`, `queue_name`, `max_concurrency`, `max_concurrency_per_key`,
  `rate_limit_max`, `rate_limit_window_secs`, `debounce_window_secs`, `batch_window_secs` and `batch_max_size`, as
  `POST /v2/jobs` names them. The sync sets those and leaves the others alone. The fields of `retry_policy` are laid
  over the stored policy one by one.
- A job and a workflow may add `schedules`: at most 100 of `{"name","cron","timezone","overlap_policy","payload"}`.
  `name` starts with `code:`, and all but `name` and `cron` may be left out. The sync brings the schedules of each job
  and workflow of the answer whose name starts with `code:` in step with this list: a field left out has its default,
  and a schedule that is not listed is deleted.
- The answer is not signed. Strait reads at most 8 MiB of it, waits at most 15 seconds, and holds it to the limits of a
  registration. A `401` or `403` answer means the endpoint refused Strait's signature, usually a wrong secret.

`describe_cases` in `signatures.json` are the describe calls and what `serve()` answers: `describe` for the answer,
`invalid_signature`, or `invalid_call`.

## How to run flows.json

Each case is a function (`code`), a call (`call`, laid field by field over the call at the top), and how a fake
Strait answers (`strait`). Sign the call, give it to `serve()` with the run token in `X-Run-Token`, and point the client
at the fake Strait. Then compare what `want` names, and only that.

The function runs `code` in order and returns the value of the last instruction. An error of a step leaves the
function. Instructions:

| op | Fields | The client calls | Value |
|---|---|---|---|
| `run` | `name`, `result` or `result_bytes` (a string of that many `x`), `error`, `fail_tries`, `sleep_ms` | a run step. It waits `sleep_ms`, then throws `error` while the try is at most `fail_tries` (0: always) | the result |
| `sleep`, `sleep_until` | `name`, `ms` or `until` | a sleep | null |
| `event` | `name`, `event`, `timeout_ms` | a wait for an event | the payload, null after a timeout |
| `invoke` | `name`, `kind`, `slug`, `input` | an invoke | the output of the child |
| `all` | `name`, `branches` (lists of instructions, labeled by index), `fail_fast` | an all | a list of `{"ok": value}` or `{"error": type}` |
| `race` | `name`, `labels`, `branches` | a race | `{"label", "value"}` |
| `select` | `name`, `waits` (label to `{"ms"}` or `{"event", "timeout_ms"}`) | a select | `{"label", "value"}` |
| `patched` | `id`, `then`, `else` | patched, then one of the two lists | the value of that list |
| `defer` | `name`, `fails` | defer, with a cleanup that throws if `fails` | null |
| `return` | `value` | nothing | `value` |

The fake Strait saves each step as section 6 says: the first save wins, a repeat gets the saved row, a request that
mixes waits and ended steps is refused. A failed try is `running` while its try is below `strait.tries[name]` (default
1) and its error has no `retry: false`, with `retry_in_ms` from `strait.retry_in_ms[name]` (default 0). A wait opens
`waiting`, or as `strait.open[name]` says. A saved race or all closes the open waits of the other branches with
`strait.branch_canceled`, and a wait that such a branch opens later is closed at once. `strait.resolve_after[name]`
resolves the waits it names when that step is saved, in the answer's `resolved`. `strait.errors` answers request number
`request` (from 1, sends again included) with `status` and `code`. `strait.pause_on_save` answers that save with
`pause`. `strait.pages` are the journal pages after a key. A defer gets `order` 1, 2, ... in the order of its saves.

`want`: `outcome`; `met`; `output`; `blocked` and `step` as `{branch, name, counter}` (compare their keys);
`error` (its `type`, and `message` if given); `ran`, the run and cleanup functions that ran, in any order, a cleanup as
`cleanup:<name>`; `saves`, the save requests that were saved, in order, without `took_ms`; `requests`, the number of
save requests with all of them the same bytes; `rows`, the journal at the end in any order, an error by its type
only; `uploads`, the number of values uploaded; `result_refs`, the steps saved with a reference.

## Testing

`go test ./protocol/workflow/v1/ -run '^TestWorkflowProtocolVectors$'` checks the files against each other, the
signing code of `internal/crypto` and the limits of `internal/domain`. `internal/workflowclient` runs every vector
file against its own code (`go test ./internal/workflowclient/`). A client in another language runs the vectors
against its own code. A change of a key, a signature or the meaning of a field breaks running
workflows, so it needs a new protocol version and not a new vector.
