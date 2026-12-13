# cmd/protocompat

Writes what is derived from [`internal/workers/protocol`](../../internal/workers/protocol/README.md): the
generated tables of the worker protocol reference (`worker-protocol.mdx` and `protocol-compat.mdx` in
`apps/docs/reference`) and the binary form of the message fixtures.

## Interface

`go run ./cmd/protocompat [-check] [-docs ../docs/reference] [-fixtures testdata/protocol]` from `apps/strait`.
With `-check` it writes nothing and exits 1 when something is out of date. `make proto-release` runs it for a
release.

## Invariants and gotchas

- It replaces only the text between the `generated:` markers of a page, and fails when a marker is gone.
- It never replaces a binary fixture: the file is what a released SDK sends, and later code must keep reading
  it. Delete the file by hand when the JSON of an unreleased version changed.
- A test compares the committed pages with the output, so an edit by hand in a table fails.
