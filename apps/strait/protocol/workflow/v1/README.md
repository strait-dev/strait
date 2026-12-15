# Workflow protocol, version 1

What Strait and a customer's code say to each other about a run of a code-first workflow, as files that a
program in any language can read. There is no product code here. The stream carries the same fields in the
messages of [worker.proto](../../../proto/worker/v1/worker.proto).

## Files

- `schemas/`: one JSON Schema (draft 2020-12) for each HTTP message. `definitions.json` holds the shared parts.
  A reader ignores a field it does not know, so the schemas accept unknown fields.
- `testdata/vectors/step-keys.json`: the bytes that are hashed for a step, the key, and the branch paths.
- `testdata/vectors/signatures.json`: signed calls and what `serve()` answers, with the edges of the time window and a
  rotation of the secret. The secrets exist only there.
- `testdata/vectors/messages.json`: messages that a schema accepts or refuses.
- `testdata/vectors/replay.json`: what one walk of the code over a journal finds.
- `testdata/examples/`: whole exchanges, message by message.
- `limits.json`: every limit. `errors.json`: every error code, refusal and error type.

## Rules of the JSON form

- Fields have the names of the `.proto` file. A field `x_json` of the stream is the JSON value `x` here.
- An `int64` is a number and never above 2^53 - 1. A time is RFC 3339 in UTC with milliseconds. A SHA-256 is
  lower case hex.
- A `value_ref` has `key`, `size` and `sha256`. On the stream they are `uri`, `size_bytes` and `sha256`.
- A result that is absent means that there is none. It is not the same as `null`.

## Testing

`go test ./protocol/workflow/v1/ -run '^TestWorkflowProtocolVectors$'` checks the files against each other, the
signing code of `internal/crypto` and the limits of `internal/domain`. A client in another language runs the
vectors against its own code. A change of a key, a signature or the meaning of a field breaks running
workflows, so it needs a new protocol version and not a new vector.
