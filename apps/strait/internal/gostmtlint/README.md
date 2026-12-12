# gostmtlint

The lint that keeps raw `go` statements out of server code. A goroutine started with one has no
owner that waits for it at shutdown, and a panic in it ends the process. Nothing imports this
package; its test runs in `go test ./...`.

## Interface

- `Check(root) ([]Problem, error)`: every `go` statement of the non-test Go files under `cmd/` and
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
2. Each file is parsed, and every `go` statement in its syntax tree is a finding.

## Invariants and gotchas

- There is no allow-list. A goroutine belongs to a `conc.WaitGroup` or a pond pool that something
  waits for.
- Neither of the two reports a panic when it happens: `conc.WaitGroup` holds it until `Wait`, and a
  pond pool puts it in the returned task. Run each pass of a loop and each pool task through
  `telemetry.RunRecovered`. This lint does not see a missing one.
- A goroutine that a library starts, such as `time.AfterFunc` or the `Go` method of the standard
  library's WaitGroup, is not a `go` statement and is not seen.

## Testing

Unit tests on fixture trees, and one test that runs the lint on this repository. Scenario ID:
`TOOL-192`.

## Changing it

A new test tool under `internal/` joins `exemptDirs` in `lint.go`.
