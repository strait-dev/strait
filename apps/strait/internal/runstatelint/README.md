# runstatelint

The lint that keeps every query that finds runs by state on an index. The state indexes of `runs`
name `index_state`, which reads `active` for queued and for running runs, so that a claim writes no
index. A query that filters on `state` alone matches none of them and reads the whole table. Nothing
imports this package; its test runs in `go test ./...`.

## Interface

- `Check(root) ([]Problem, error)`: every query in the non-test Go files under `cmd/` and `internal/`
  of `root` that finds runs by `state` without `index_state`, and every exemption that has no reason
  or exempts nothing.

## Hides

How a statement is put together from string literals and package-level names, and how its queries,
table aliases and conditions are told apart.

## Seams

None.

## Edges

Imports only the standard library (tests add testify). Nothing imports it.

## Data

None. It reads Go files.

## How it works

1. `Check` walks `cmd/` and `internal/`. It skips `_test.go` files, `testdata`, and the test tools
   `internal/crash`, `internal/loadtest` and `internal/testutil`.
2. Each string expression is joined across `+`. A package-level name in it is replaced by its value,
   also one of another package; any other part is unknown and left out.
3. Each query in the text, and each one inside it, is checked on its own. It is a finding when its
   `WHERE` or `ON` compares the `state` of `runs` with `=`, `IN` or `= ANY`, and compares neither
   `index_state` nor the `id` of the run.

## Exemptions

A query that another index serves names that index in a comment directly above the statement, or
above the string:

```go
// state-ok: idx_runs_parent finds the children.
query := `SELECT id FROM runs WHERE parent_run_id = $1 AND state = 'queued'`
```

The reason is required. A comment that exempts nothing is a finding too, so it goes away with its
query.

## Invariants and gotchas

- A filter on both columns keeps both: `index_state` picks the index, `state` decides. Only a count
  that needs queued and running together may use `index_state` alone.
- A condition written as `(r.state = 'queued') IS TRUE` is not a finding. The run path uses that form
  to keep the planner on the primary key.
- It does not see a statement whose `FROM runs` and whose condition are in strings that only the
  running program joins, unless the condition names the alias `r`. The plan tests in
  `internal/store` (`TestRunStateQueriesUseTheirIndex`) cover the queries that matter most.

## Testing

Unit tests on fixture code, and one test that runs the lint on this repository. Scenario ID:
`TOOL-212`.

## Changing it

A new test tool under `internal/` joins `exemptDirs` in `lint.go`.
