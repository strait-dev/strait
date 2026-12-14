# Big values

## Promise

A committed reference points to a value that exists, for as long as the run that holds it exists. Every
object in storage has a row, so a sweep finds it without listing the bucket. In the end an object exists
only while something refers to it. All of this holds with an upload, the transaction that stores the
reference, the delete of the run and two sweeps at the same time, and with a process that dies between any
two steps.

## What each action stands for

| Action | Code |
|---|---|
| `Reserve` | `Values.reserve` in `bigvalue.Values.Put`: the row in state `uploading`, committed before the first byte |
| `Land` | object storage stores the object, also when the process that sent it has died |
| `UploadFails` | the upload fails and storage kept nothing |
| `PutCrash` | the process dies, or loses the answer, while its request is on the way |
| `MarkStored` | `Values.markStored`: state `stored`, or `bigvalue.ErrUploadExpired` when a sweep has the row |
| `Use` | `bigvalue.Values.Use` and the commit of the transaction that stores the reference |
| `DeleteRun` | `bigvalue.Values.Release` and the commit of the transaction that deletes the run |
| `Lapse` | `sweep_after` passes: the grace period, or the lease of a sweep |
| `SweepRead` | the read without a lock inside `Values.claim` |
| `SweepClaim` | the locking read of `Values.claim`, its second look at `sweep_after`, and the commit of state `deleting` |
| `SweepRemove` | `bigvalue.Objects.Delete` |
| `SweepForget` | `Values.forget`: the row goes |
| `SweepCrash` | the sweep dies, or storage refuses the delete |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/bigvalue-sweep
everystate BigValue.tla                                             # exit 0, 1,178 states
everystate -config BigValueBroken.cfg BigValue.tla                  # exit 12, ReferenceHasItsObject
everystate -config BigValueBrokenBlindUse.cfg BigValue.tla          # exit 12, ReferenceHasItsObject
everystate -config BigValueBrokenRowFirst.cfg BigValue.tla          # exit 12, ReadableHasItsObject
everystate -config BigValueBrokenNoReservation.cfg BigValue.tla     # exit 12, EveryObjectIsKnown
everystate -config BigValueBrokenRunTakesUploads.cfg BigValue.tla   # exit 12, EveryObjectIsKnown
everystate -config BigValueBrokenShortGrace.cfg BigValue.tla        # exit 12, EveryObjectIsKnown
everystate -config BigValueBrokenNoSweep.cfg BigValue.tla           # exit 13, NoOrphanForEver
```

The broken configurations remove one guard each:

- `BigValueBroken.cfg`: a sweep trusts its read without a lock. A transaction takes the value into use
  between the read and the claim, and the sweep deletes a value in use.
- `BigValueBrokenBlindUse.cfg`: a reference is stored without a look at the state. A sweep has the value
  already.
- `BigValueBrokenRowFirst.cfg`: the row says `stored` before the object is there.
- `BigValueBrokenNoReservation.cfg`: no row before the upload. A crash after it leaves an object that the
  database does not know.
- `BigValueBrokenRunTakesUploads.cfg`: the delete of a run also takes an upload in flight. The object
  lands after it was deleted.
- `BigValueBrokenShortGrace.cfg`: the grace period is shorter than a request can live, with the same end.
- `BigValueBrokenNoSweep.cfg`: no sweep runs.

## Bounds and limits

One value, two sweeps, two deaths. Values do not touch each other: `Use` and a batch lock several rows,
always in id order, which is not modelled. The model takes it as given that a reservation outlives every
request sent for it. `bigvalue.New` holds that: it refuses a grace period that is not at least 15 minutes
longer than the upload timeout, because S3 refuses a request signed longer ago than that. The row lock
makes `Use` one step with the commit of its caller.
