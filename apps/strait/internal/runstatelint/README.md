# runstatelint

Two checks of the SQL on `runs`. Nothing imports this package; its tests run in `go test ./...`.

- **State.** The state indexes of `runs` name `index_state`, which reads `active` for queued and for
  running runs, so that a claim writes no index. A query that filters on `state` alone matches none of
  them and reads the whole table.
- **Kind.** A row of `runs` is a job run, a pipeline run or a run of another kind. A statement written
  for jobs that also reaches a pipeline run counts it, ends it or queues it without a sign. So each
  statement says which kinds it covers.

## Interface

- `Check(root) ([]Problem, error)`: every query in the non-test Go files under `cmd/` and `internal/`
  of `root` that finds runs by `state` without `index_state`, and every exemption that has no reason
  or exempts nothing.
- `CheckKinds(root) ([]Problem, error)`: every statement on `runs` in the same files that neither
  compares `kind` nor has a `run-kinds` comment, every `INSERT INTO runs` without the column `kind`, and
  every such comment that is wrong or not needed.
- `CheckKindsTree(root) ([]Problem, error)`: the same without the statements the allow-list covers,
  and every entry of the list that covers more statements than there are.
- `ParseKindsAllowList(r) ([]KindsEntry, error)`: the entries of the allow-list.

## Hides

How a statement is put together from string literals and package-level names, and how its queries,
table aliases and conditions are told apart.

## Seams

None.

## Edges

Imports only the standard library (tests add testify). Nothing imports it.

## Data

None. It reads Go files and `kinds_allowlist.txt`.

## How it works

1. `Check` walks `cmd/` and `internal/`. It skips `_test.go` files, `testdata`, and the test tools
   `internal/crash`, `internal/loadtest` and `internal/testutil`.
2. Each string expression is joined across `+` and across the arguments of a `fmt.Sprintf`. A
   package-level name in it is replaced by its value, also one of another package, and so is a
   constant or a variable of the function that has one value; any other part is unknown and left out.
3. Each query in the text, and each one inside it, is checked on its own. It is a finding when its
   `WHERE` or `ON` compares the `state` of `runs`, also a cast one, with `=`, `IN` or `= ANY`, and
   compares neither `index_state` nor the `id` of the run. Each side of an `OR` has to compare one of
   them, because one side without it reads the whole table.

## Exemptions

A query that another index serves names that index in a comment directly above the statement, or
above the string:

```go
// state-ok: idx_runs_parent finds the children.
query := `SELECT id FROM runs WHERE parent_run_id = $1 AND state = 'queued'`
```

A local constant that is a finding on its own is exempted where it is declared, and not again where a
longer statement uses it. The reason is required. A comment that exempts nothing is a finding too, so it goes away with its
query.

## Run kinds

A statement that does not compare `kind` says why it is right, in a comment at the same place:

```go
// run-kinds: job, workflow, agent. The id comes from a claim.
```

The kinds are those of `domain.RunKind`, or `all` for a statement that is right for every kind, also
for one that is added later. The reason is required.

"It finds runs by index_state." holds because a kind that jobs code must not see, such as a pipeline
run, has values of `index_state` of its own.

### The allow-list

[`kinds_allowlist.txt`](kinds_allowlist.txt) holds the statements whose kinds are not decided, one name
of a file per line, with the number of its open statements and the work item that decides them. An
entry that covers too many is a finding. `testdata/kinds.start` is the list as it was first written, and
a test holds the list to it, so it can only shrink. To decide a statement, compare `kind` in it or give
it the comment, then lower or remove its entry.

## Invariants and gotchas

- A filter on both columns keeps both: `index_state` picks the index, `state` decides. Only a count
  that needs queued and running together may use `index_state` alone.
- A condition written as `(r.state = 'queued') IS TRUE` is not a finding. The run path uses that form
  to keep the planner on the primary key.
- It does not see a statement whose `FROM runs` and whose condition are in strings that only the
  running program joins, unless the condition names the alias `r`. The plan tests in
  `internal/store` (`TestRunStateQueriesUseTheirIndex`) cover the queries that matter most.

- `CheckKinds` trusts the comment. It does not see a condition that only the running program adds,
  or SQL inside a database function.

## Testing

Unit tests on fixture code, and one test for each check that runs it on this repository. Scenario IDs:
`TOOL-212` (state) and `TOOL-213` (kind).

## Changing it

Never add a line to `testdata/kinds.start`. A function that is renamed or moves takes its line along in
both files. A new test tool under `internal/` joins `exemptDirs` in `lint.go`.
