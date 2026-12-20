# bigvalue

A big value is a payload or a result that is too large for its row. This module owns its object in object
storage, the `big_values` row that follows the object from before the upload until after the delete, and the
`big_value_refs` rows that say who refers to it.

`cmd/strait` builds one `Values` for each pool that uses it: the API (triggers, the routes of a run token and the
downloads), the executor, the sweep, and the pipeline engine of each path.

## Interface

- **`New(db, objects, opts)`**: `db` is a `store.ScopedPool`. `Options` hold the grace period (24 hours) of an
  upload that nothing refers to, the time limit of an upload (5 minutes), and how many values (200) and bytes
  (500 MB) one run may have uploaded at a time. With nil `objects`, what needs object storage fails with
  `store.ErrBlobStoreNotConfigured`. `Configured` says so, also on a nil `Values`.
- **`Run`, `Step`, `Event`** name an `Owner`: a project and a row of it. Every call but a sweep is bound to one.
- **`Put(ctx, run, size, sha256, body)`** streams a value of a run and returns its `domain.ValueRef`.
  **`Save(ctx, run, data)`** does it for bytes already in memory. Call them outside a transaction.
- **`Use(ctx, tx, owner, from, refs...)`** makes `owner` refer to values that `from` uploaded or refers to. Call it
  once, in the transaction that writes the references. It takes all of them or none, and a repeat succeeds.
  **`TakeResult(ctx, run, ref)`** is `Use` for the result of a run, in a transaction of its own.
- **`Release(ctx, tx, owners...)`** goes in the transaction that deletes the owners.
- **`Resolve`**, **`Open`** and **`Load`** return the reference under a key, the bytes as a stream, and all bytes.
- **`Copy(ctx, from, run, ref)`** gives a run a value of its own with the same bytes.
- **`Sweep(ctx, limit)`** deletes one batch of values without an owner, and **`Backlog`** says what waits for it.

| Error | Meaning |
|---|---|
| `*domain.PayloadTooLargeError` | Over 10 MB. Nothing was written |
| `*store.BigValueLimitError` | The run has uploaded as many values or bytes as it may. Nothing was written |
| `*store.BigValueIntegrityError` | The bytes have another size or hash than declared or stored, or the reference was changed. Do not retry |
| `*store.BigValueUnavailableError` | Object storage failed, and the same call may work later. When it wraps `store.ErrBlobNotFound` this owner has no such value |
| `store.ErrBigValueExpired` | The upload outlived its grace period. Upload again |
| `store.ErrInvalidValueOwner`, `store.ErrInvalidBigValue` | A malformed id, size or hash |

## A step or an event with a large value

A step runs inside a run. The run uploads the value with `Put`, which needs its run token and nothing new. The
transaction that saves the step (`store.SaveWorkflowStepsTakingValues`) then takes the value with the run as its
owner, as the output of a call and the result of a child in a parent's journal are taken: the steps of a run go with
the run, and the statement that deletes runs releases it. A save that names a value the run did not upload and does
not own, or one with another size or hash, saves nothing and is refused `value_missing`. An event that several steps
took is one more owner of the same value. Nothing else is needed: the sweep already looks for every kind of owner.

## A step of a pipeline with a large output

The step of a pipeline and the undo of one are owners of the kind `step`, and outlive their job runs. The transaction that
writes the output into the step takes the value with `store.TakeEachBigValue`, which is `Use` for many owners that each have
their own source, in two statements. `internal/pipelines` loads and uploads the values before that transaction. The delete of the
pipeline run, or of its pipeline, releases them.

## Hides

The states of a row, the leases of a sweep, how a hash is checked while bytes pass, and how the S3 client is
made to send a body it can read only once.

## Seams

- `Objects`: `Put`, `Open` and `Delete` of one object. `S3Objects` is the only adapter. Hypothetical.
- `S3API`: the AWS client and, in tests, `blobfake`. Real.

## Edges

Imports `domain` and `store`, the AWS SDK and tick. The statements that others run in their own transactions are in
[`internal/store/bigvalue.go`](../store/bigvalue.go), because the delete of runs and the intake of a run are there.
Built by `cmd/strait`. `rest`, `worker`, `pipelines` and `scheduler` each declare the few methods they call and do not import it.

## Data

Owns `big_values` and `big_value_refs`. Neither has a foreign key to runs or projects: the payload of a run is
uploaded before the run exists, and a row outlives its run and its project until the object is gone. The key of an
object is `values/<project id>/<row id>`. The rows that hold one are `runs.payload_ref` and `runs.result_ref`, the saved
steps and waits of a workflow run, `pipeline_step_runs.output_ref`, and `original_output_ref` and `output_ref` of
`compensation_runs`.

| State | The object | `sweep_after` |
|---|---|---|
| `uploading` | may exist | the end of the grace period |
| `stored` | exists | when a sweep looks for owners: the end of the grace period, or the delete of an owner |
| `used` | exists, and an owner refers to it | none, so no sweep reads it |
| `deleting` | may be gone | the lease of the sweep that has it |

`upload_ends_at` is when object storage can take no upload of the value any more.

## How it works

The object always comes before the row that says it can be read, and that row before the reference. One row is
written even earlier: the reservation, which promises nothing and only makes a crash findable.

| Step | A crash after it leaves | What cleans it up |
|---|---|---|
| 1. `Put` inserts the row, `uploading` | a row, perhaps an object that still arrives | the sweep, after the grace period |
| 2. `Put` uploads the object | the same | the sweep, after the grace period |
| 3. `Put` sets the row to `stored` | a value that nothing refers to | the sweep, after the grace period |
| 4. `Use` adds the owner and sets the row to `used`, in the transaction that writes the reference | nothing: both or neither | the delete of the owner |
| 5. The delete of an owner removes its row and sets the value to `stored`, due when no upload can arrive any more | a value that is due | the next sweep |
| 6. A sweep locks a due value and looks for owners. With one it is `used` again, without one `deleting`, with a lease | a leased row and its object | a sweep, after the 10 minute lease |
| 7. It deletes the object | a row without an object | a sweep, after the lease: a delete of nothing succeeds |
| 8. It deletes the row | nothing | |

An upload that fails keeps its reservation, because a request whose answer was lost may still have stored the
object.

## Invariants and gotchas

- **Only the sweep decides who was the last owner**, under the lock of the value. A delete of an owner does not count
  the others, so two owners deleted at the same time cannot each think that the other one stays.
- **`Use` and a sweep meet on that lock.** If the sweep was first, `Use` finds `deleting` and refuses, so the
  reference is never committed. No state leads out of `deleting`.
- **Nothing is deleted before `upload_ends_at`.** Bytes that arrive late would otherwise bring the object back after its
  delete, with nothing that knows of it. S3 refuses a request signed more than 15 minutes ago.
- **Nobody gets all bytes of a wrong value.** The reader holds back the last read until the size and hash match.
  On the way in, storage therefore sees a body shorter than declared and refuses it. The request is also signed
  over the declared hash, so S3 checks it on its side.
- **An upload is sent once.** The stream cannot be read again, so the SDK does not retry. The caller does, with a
  new `Put`, and the first reservation is swept.
- **A reader has what it refers to, and a run also what it uploaded.** Any other key is not found, and the answer is the
  same when the value exists.
- **A child run gets a copy**, also in the same project, so it does not depend on what becomes of its parent.
- Locks are taken in id order by every statement. Two calls of `Use` in one transaction can still deadlock with
  another transaction that does the same, so make one call.
- **No lifecycle rule on the bucket.** A rule counts from the upload and does not know that a value is in use: a run can be
  open, and be kept after its end, for longer than any age a rule could name. Objects also carry no tag. In a bucket
  with versions a delete only adds a marker, so a rule that expires old versions is right there.

## Testing

Integration tests (prefix WFL, and PROTO-020) run as the application role, under row level security, on a real
PostgreSQL and the S3 adapter over `blobfake`. The wire tests use the real SDK client against a local
server. `cmd/strait/big_values_integration_test.go` drives job runs end to end.
[specs/bigvalue](../../specs/bigvalue/README.md) is the model of the whole life of a value.

Put and get of 1 MB, with the real client over loopback HTTP and a real database (4 vCPU): 2.0 ms and 1.7 ms,
with 79 KB and 37 KB of memory each:

```bash
cd apps/strait && go test -tags integration -run '^$' -bench BigValue -benchmem ./internal/bigvalue
```

## Changing it

A new state or a new order of steps changes the model first, then `big_values_state_check`, this README and
[data and tenancy](../../docs/architecture/data-and-tenancy.md#big-values). A new S3 call goes into `S3API`. A new kind
of owner goes into `big_value_refs_owner_kind_check`.
