# gostmtlint

The lint that keeps raw `go` statements out of server code. A goroutine started with one has no
owner that waits for it at shutdown, and a panic in it ends the process. Nothing imports this
package; its test runs in `go test ./...`.

## Interface

- `Check(root) ([]Problem, error)`: every `go` statement and every use of `sync.WaitGroup.Go` of the non-test Go files under `cmd/` and
  `internal/` of `root`.

## Hides

How files are found and read. A file is parsed whatever its build constraints are, so one behind a
tag is read too.

## Seams

None.

## Edges

Imports only the standard library (tests add testify). Nothing imports it.

## Data

None. It reads Go files.

## How it works

1. `Check` walks `cmd/` and `internal/`. It skips `_test.go` files, `testdata`, and the test tools
   `internal/crash`, `internal/loadtest` and `internal/testutil`.
2. Each file is parsed, and every `go` statement in its syntax tree is a finding. So is
   each `Go` of a name that the package gives to a `sync.WaitGroup`.

## Invariants and gotchas

- There is no allow-list. A goroutine belongs to a `tick.Run`, a `tick.Scope` or a `pool.Pool` that
  something waits for.
- A `tick.Scope` cancels its other tasks when one panics. Run each pass of a loop through
  `telemetry.RunRecovered`. This lint does not see a missing one.
- `sync.WaitGroup.Go` is found by the name of the variable or field, per package and not by type. A
  name counts when it is declared with the type, or set to a literal, its address or `new`; so does a
  struct that embeds a `WaitGroup`, an alias of one, and `sync` under another import name. A group
  that comes out of a function, a map or a slice without a name of its own is not seen.
- A goroutine that a library starts, such as `time.AfterFunc`, is not seen.
- `CheckImports` refuses conc, pond and failsafe-go in every Go file, tests and test tools included.

## Testing

Unit tests on fixture trees, and one test that runs the lint on this repository. Scenario ID:
`TOOL-192`.

## Changing it

A new test tool under `internal/` joins `exemptDirs` in `lint.go`.
