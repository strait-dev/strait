# bigvalue

A big value is a payload or a result that is too large for its row. This module owns its object in object
storage and the `big_values` row that follows the object from before the upload until after the delete.
Nothing calls it yet. It is meant for the routes and streams that receive values, the writes that store a
reference, the deletes of runs and projects, and one background loop.

## Interface

- **`New(db, objects, opts)`**: `db` is a `store.ScopedPool`. `Options.Grace` (24 hours) is how long an
  upload that nothing refers to is kept, and `Options.UploadTimeout` (5 minutes) ends a slow one. `New`
  refuses a grace period that is not at least 15 minutes longer than the timeout. With nil `objects`, what needs
  object storage fails with `store.ErrBlobStoreNotConfigured`.
- **`Put(ctx, owner, upload, body)`** streams a value and returns its `domain.ValueRef`. `Upload` declares
  the size and the SHA-256 first. Call it outside a transaction.
- **`Use(ctx, tx, owner, refs...)`** takes values into use. Call it once, in the transaction that stores the
  references, before they are written. It takes all of them or none, and a repeat succeeds.
- **`Resolve(ctx, owner, key)`** returns the reference under a key. **`Open(ctx, owner, ref)`** returns the
  bytes as a stream.
- **`Release(ctx, tx, projectID, runIDs...)`** goes in the transaction that deletes runs, and
  **`ReleaseProject(ctx, tx, projectID, limit)`** in the batches of a project purge, until it returns 0.
  **`DeleteRun(ctx, owner)`** deletes the values of one run at once.
- **`Sweep(ctx, limit)`** deletes one batch of values that nothing refers to. `SweepResult.Claimed` equal to
  the limit means there may be more.

`Owner` is a project and a run, and every call but a sweep is bound to both. `Release` names the runs of one
project.

| Error | Meaning |
|---|---|
| `*domain.PayloadTooLargeError` | Over 10 MB. Nothing was written |
| `*store.BigValueIntegrityError` | The bytes have another size or hash than declared or stored, or the reference was changed. Do not retry |
| `*store.BigValueUnavailableError` | Object storage failed, and the same call may work later. When it wraps `store.ErrBlobNotFound` this owner has no such value |
| `ErrUploadExpired` | The upload outlived its grace period. Upload again |
| `ErrInvalidOwner`, `ErrInvalidUpload` | A malformed id, size or hash |

## Hides

The states of a row, the leases of a sweep, how a hash is checked while bytes pass, and how the S3 client is
made to send a body it can read only once.

## Seams

- `Objects`: `Put`, `Open` and `Delete` of one object. `S3Objects` is the only adapter, over the `S3API` calls
  and `store.S3BlobStore`. Hypothetical.
- `S3API`: the AWS client and, in tests, `store/blobfake`. Real.

## Edges

Imports `domain` and `store`, the AWS SDK and tick. Imported by nothing yet.

## Data

Owns `big_values`. It has no foreign key to runs or projects: the payload of a run is uploaded before the run
exists, and a row outlives its run and its project until the object is gone. The key of an object is
`values/<project id>/<row id>`.

| State | The object | `sweep_after` |
|---|---|---|
| `uploading` | may exist | the end of the grace period |
| `stored` | exists, and nothing refers to it | the end of the grace period, counted again from here |
| `used` | exists, and the run refers to it | none, so no sweep can find it |
| `deleting` | may be gone | now, or the lease of the sweep that has it |

## How it works

The object always comes before the row that says it can be read, and that row before the reference. One row is
written even earlier: the reservation, which promises nothing and only makes a crash findable.

| Step | A crash after it leaves | What cleans it up |
|---|---|---|
| 1. `Put` inserts the row, `uploading` | a row, perhaps an object that still arrives | the sweep, after the grace period |
| 2. `Put` uploads the object | the same | the sweep, after the grace period |
| 3. `Put` sets the row to `stored` | a value that nothing refers to | the sweep, after the grace period |
| 4. `Use` sets it to `used`, in the transaction that writes the reference | nothing: both or neither | the delete of the run |
| 5. `Release` sets it to `deleting`, in the transaction that deletes the run | a row that is due | the next sweep |
| 6. A sweep takes due rows to `deleting` with a lease, and commits | a leased row and its object | a sweep, after the 10 minute lease |
| 7. It deletes the object | a row without an object | a sweep, after the lease: a delete of nothing succeeds |
| 8. It deletes the row | nothing | |

An upload that fails keeps its reservation, because a request whose answer was lost may still have stored the
object.

## Invariants and gotchas

- **A sweep never takes a value in use.** It and `Use` meet on the lock of the row. The sweep looks at
  `sweep_after` again once it holds the lock, and a value in use has none. If the sweep was first, `Use` finds
  `deleting` and refuses, so the reference is never committed. No state leads out of `deleting`.
- **A grace period outlives every upload request.** Otherwise an object could arrive after its delete. The
  timeout of `Put` starts before the grace period, and S3 refuses a request signed more than 15 minutes ago.
- **`Release` leaves `uploading` rows alone** for the same reason. They end with their grace period.
- **Nobody gets all bytes of a wrong value.** The reader holds back the last read until the size and hash match.
  On the way in, storage therefore sees a body shorter than declared and refuses it. The request is also signed
  over the declared hash, so S3 checks it on its side.
- **An upload is sent once.** The stream cannot be read again, so the SDK does not retry. The caller does, with a
  new `Put`, and the first reservation is swept.
- **A value belongs to one run.** A run that passes a value on to a child needs a copy under the child.
- Locks are taken in id order by every statement. Two calls of `Use` in one transaction can still deadlock with
  another transaction that does the same, so make one call.
- A lifecycle rule of the bucket counts from the upload and does not know that a value is in use. Set one only
  far above the longest life of a run. `Upload.RetentionDays` is 0 for a store that has no tags.
- In a bucket with versions, a delete only adds a marker. Add a rule that expires old versions.

## Testing

Integration tests (prefix WFL, and PROTO-020) run as the application role, under row level security, on a real
PostgreSQL and the S3 adapter over `store/blobfake`. The wire tests use the real SDK client against a local
server. [specs/bigvalue-sweep](../../specs/bigvalue-sweep/README.md) is the model of the whole life of a value.

Put and get of 1 MB, with the real client over loopback HTTP and a real database (4 vCPU): 2.0 ms and 1.7 ms,
with 79 KB and 37 KB of memory each:

```bash
cd apps/strait && go test -tags integration -run '^$' -bench BigValue -benchmem ./internal/bigvalue
```

## Changing it

A new state or a new order of steps changes the model first, then `big_values_state_check`, this README and
[data and tenancy](../../docs/architecture/data-and-tenancy.md#big-values). A new S3 call goes into `S3API`.
