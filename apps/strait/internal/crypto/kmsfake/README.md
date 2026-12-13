# kmsfake

An in-process stand-in for the AWS KMS API. It speaks the KMS JSON protocol over HTTP, so the
real SDK client serializes, signs and decodes errors as it does against AWS.

## Interface

`New` starts a `Server`, and `Client` returns a real KMS client pointed at it, with SDK retries
off. Tests create keys, rotate them, disable or delete them, inject failures (`Fail`, `Delay`)
and read back the calls received (`Requests`).

## Invariants and gotchas

It answers `GenerateDataKey` and `Decrypt` for symmetric keys only. It is not a security
boundary and no product code may import it.

## Testing

Test code, used by `internal/crypto`, `internal/projects` and `internal/worker`.
