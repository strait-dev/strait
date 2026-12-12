# keyprovidertest

The contract every `crypto.KeyProvider` passes, as a test suite. See
[crypto](../README.md) for the seam.

## Interface

- `Run(t, harness)`: the contract checks, including that unwrapping in batches answers as one
  key at a time does.
- `Harness`: what an adapter supplies to the suite. `Local` and `KMS` build the two there are,
  the second against [kmsfake](../kmsfake/README.md), and `Harnesses` returns both.

## Invariants and gotchas

A new key provider joins `Harnesses`, so every consumer's tests run against it too.

## Testing

It is test code. `internal/crypto` and `internal/projects` run it.
