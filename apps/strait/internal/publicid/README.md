# publicid

Gives ids their public form, such as `run_01ma47ahe7fhfrztc0j3r8me8g`, at the moment they leave Strait.

## Interface

- `Encode`: one id with the prefix of its kind.
- `Target`: the id of the job, pipeline or workflow of a run, by the kind of the run.
- `Approver` and `StoredApprover`: an entry of a list of approvers, `apikey:<id>` or `role:<id>`, on its way out and in.
- `Object`: a JSON message with the ids of its own fields changed.
- `UUID`: the way back, for the fake receivers of the tests.

All but `UUID` leave an id that has no public form as it is: one that is public already, the text id of another
system such as an identity provider, and a UUID that is not version 7.

## Hides

Which field of a message holds which kind of id, and changing a value in a JSON text without changing another byte.

## Seams

None. It is a pure function of its input.

## Edges

Imports `domain`. Imported by whatever sends a message (`events`, `webhook`, `notification`, `logdrain`, `dispatch` and
`workers`), and by `rest`, `bundle`, `pipelines`, `projects`, `scheduler` and `usage`.

## Data

None. The database, the idempotency hashes and the Record keep the UUID.

## How it works

`Object` reads the members of the object with their places in the text, picks the prefix of each known field, and copies
everything between two changed values. The kind of a run, from `kind` or from a `workflow_id` beside it, chooses the
prefix of `job_id`, `version_id` and of the `id` in `target`.

## Invariants and gotchas

- Call it last. A dedupe key, a signature key or a lookup made from an id uses the UUID, so it is made before.
- `Object` reads the fields Strait names and the object `target`, and nothing below another field: a result or the data
  of a log line is the customer's, and an id in it is sent as they wrote it.
- A new field that holds an id has to be added to `fieldPrefixes`. The tests of each channel read every field of a sent
  message and fail on a bare UUID.

## Testing

`go test ./internal/publicid/...`. `publicidtest` finds a bare UUID in a sent message, for the tests of each channel.

## Changing it

A new kind of id gets its prefix in `internal/domain/ids.go` and its fields in `fieldPrefixes`. A new channel calls
`Object` or `Encode` last and gets a test with `publicidtest.Bare`.
