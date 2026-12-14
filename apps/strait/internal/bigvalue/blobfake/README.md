# blobfake

An in-process stand-in for the S3 calls the blob store makes, so a test runs the real S3 adapter
over objects it can inspect and damage.

## Interface

`New` returns an `S3` that holds objects in memory. `Fail` makes every later call return an
error, `RefuseDelete` refuses the deletes of one key, `Remove` deletes an object as a lifecycle rule would, and `Replace` changes its bytes.

## Invariants and gotchas

It implements `PutObject`, `GetObject` and `DeleteObject` only. A new S3 call in the blob store needs a method
here.

## Testing

Test code, used by `internal/bigvalue` and the packages that wire it.
