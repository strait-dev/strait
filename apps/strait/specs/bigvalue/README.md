# Large values in object storage

Values over 256 KiB: the row that reserves a key, the upload by the client, the save that refers to it, the sweep of orphans
and the delete with the owner.

The model came before most of the code (P5-18). Ticket P5-17 fills in the Go names. `internal/store/bigvalue.go` has the
write and the read today, and nothing that deletes.

## Promises

1. A row never refers to an object that is missing or holds the bytes of another value (`NoBrokenReference`).
2. An object that no row refers to goes away for good (`NoOrphanForEver`).

## Rules the code must follow

1. **Reserve first.** A row of a table `big_values` (key, project, size, hash, state, the end of the upload link) is committed
   before the client gets a link to upload. A crash then leaves a row that a sweep finds, and nobody has to list the bucket.
2. **States:** `pending` to `used` by a save, `pending` to `deleting` by the sweep, `used` to `deleting` by the delete of the last
   owner. Each is an `UPDATE ... WHERE state = ...` on that row, so a save and a sweep cannot both win. A save
   whose value is not `pending` or `used` any more is refused, and the client uploads again. The step does not run again.
3. **Upload, then save.** The client sends the save after object storage confirmed the upload.
4. **Each try has a key of its own**, never the key of the step. A second try with another result would replace the bytes
   under a saved reference. The link is signed for the size and the SHA-256 of the bytes, so it cannot store others.
5. **Delete the object, then the row.** Both can be repeated. The row stays until the upload link has ended plus the longest time an
   upload takes, and the object is deleted once more then: bytes that arrive after the first delete would stay for ever.
6. **A value can have several owners**: an event and the step rows that took it, or a replay that shares its input. Each owner has a row in `big_value_refs`.
   The delete of an owner locks the `big_values` row, removes its own reference, and only the last one starts the delete of the object.
7. **No lifecycle rule deletes a value that is in use.** `PutBlob` tags an object today with the retention days of its project, counted
   from the upload. A run may be open for longer than that, and its steps then refer to objects that are gone. The tag must go,
   or be far above the longest life of a run.

## Where the design was not complete

- "Deletes with the run and a sweep for orphans" (P5-17) is not enough for a value with two owners (rule 6): retention deletes an event after 7 to 30
  days while a step row still refers to its payload (WFL-086).
- The tag of rule 7 is a bug of today's design for every long run.

## What each action stands for

| Action | Code to write |
|---|---|
| `Start`, `Arrive`, `Confirm`, `LinkEnds` | the reservation and its link; the bytes arrive, once or again; the client hears of it; the link ends |
| `Save` | the save of a step or an event with a reference |
| `Sweep`, `SweepLate` | the sweep of old reservations; as a read and a later write only in a Broken configuration |
| `DeleteOwner`, `DeleteObject`, `DropRow` | the delete of a run or event, of the object, and of the row |
| `TagDeletes` | a lifecycle rule of the bucket; only in a Broken configuration |

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `BigValue.cfg`, `BigValueLive.cfg` | the rules: 2 values, 2 owners, uploads that repeat or come late | hold, 1,072 states |
| `BigValueBroken.cfg` | the sweep reads, and deletes later | breaks `NoBrokenReference` |
| `BigValueBrokenNoRow.cfg` | no row before the upload | breaks `NoOrphanForEver` |
| `BigValueBrokenSaveFirst.cfg` | the save comes before the end of the upload | breaks `NoBrokenReference` |
| `BigValueBrokenStepKey.cfg` | the key is the one of the step | breaks `NoBrokenReference` |
| `BigValueBrokenLateUpload.cfg` | the row goes with the first delete | breaks `NoOrphanForEver` |
| `BigValueBrokenOneOwner.cfg` | the delete does not look for other owners | breaks `NoBrokenReference` |
| `BigValueBrokenTag.cfg` | a lifecycle rule deletes by age | breaks `NoBrokenReference` |

A kill is the stop between any two steps: every step is one transaction or one call to object storage, and nothing is kept in memory.

## Run

```sh
cd apps/strait
scripts/check-specs.sh bigvalue
```
