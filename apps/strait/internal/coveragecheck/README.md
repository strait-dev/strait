# coveragecheck

The coverage check. It reads the coverage matrices of the Strait v2 plan (one markdown file
per module, plus an index) and the Go tests in this repository, and fails when a matrix
contradicts itself, its index, or the tests. It replaces the port ledger. Nothing in the
server imports it; the `cmd/coveragecheck` command runs it. This repository's `build and vet` job
and the plan repo's CI job `coverage.yml` call that command with the plan checkout and this repo
side by side.

## Interface

- `Check(Options) Result`: runs every check. `Options.CoverageDir` holds the matrices,
  `README.md`, and `conventions.md`; `Options.SrcDir` is the Go module root (`apps/strait`)
  that Test column paths are relative to. `QuestionsFile`, `CodeownersFile`, `Skip`, and
  `PhaseEnd` are optional. `Result.Problems` is sorted by file, line, and rule; an empty list means pass.
- `Problem{Rule, File, Line, Row, Message}`; `Problem.String()` prints
  `file:line [rule] row: message`. The rule names are the `Rule*` constants, listed in `Rules`.
- `Run(args, stdout, stderr) int`: the command. Flags: `-coverage`, `-src`, `-questions`,
  `-codeowners`, `-skip rule,rule`, `-phase-end phase`, `-redact`, `-max N` (default 20, 0 prints
  every problem; with `-phase-end` the default is every problem). `-redact` prints each problem as
  `file:line [rule] row` without its message, which can quote a matrix cell; CI uses it because the
  plan is private and the log is not. Exit 0
  when clean, 1 when any check fails or the coverage directory cannot be read, 2 for a bad
  command line. It prints the first 20 problems, a line of problem counts per rule, and a
  summary line.

Run it from the repo root against the plan checkout:

```bash
cd apps/strait && go run ./cmd/coveragecheck -coverage ../../docs/coverage -src .
```

The phase-end gate is the same command with the phase that is closing. Run it once when a
phase ends, not on every change:

```bash
cd apps/strait && go run ./cmd/coveragecheck -coverage ../../docs/coverage -src . -phase-end P3
```

The checks, by rule name (the rows are `TOOL-039` to `TOOL-052` in `tools.md`):

| Rule | What it checks |
|---|---|
| `sections` | The header (title and `_Last updated:` line) and the Summary, Dimensions, Matrix, Gaps, Unmapped, Retired, Notes, and Open questions sections are present; the Matrix table has rows |
| `row-format` | The Matrix header has the 8 columns; each row has 8 cells, an ID, a `stays`, `changes`, or `new` v2 value, and a status mark |
| `id-duplicate`, `id-prefix`, `id-retired` | IDs are unique; each prefix is in `conventions.md` and belongs to the file that owns it; a retired ID is not used again |
| `summary` | The Summary counts, coverage fraction and percent, total, retired count, By phase line, and By v2 line equal the rows |
| `index` | `README.md` lists every matrix and its rows, status counts, percent, open questions, and phases equal the file; its Totals and By phase tables equal the sums |
| `proof`, `proof-id` | A covered row cites `file:line` of a Go test that exists, the line is inside a test function, and the function name or a string literal in it carries the row ID. A TypeScript test of this repository needs a file and a line that exist, and a test of another repository (`strait-dev/...`, or the `sdk` layer) is taken as given |
| `orphan-id` | A scenario ID in a Go test name or string has a row; a retired ID in a test is reported |
| `missing-has-test` | A row marked missing has no Go test that names its ID |
| `partial-note` | A partial row says what is missing |
| `na-reason`, `na-approval` | A not-applicable row has a reason, and CODEOWNERS gives the coverage directory an owner, which is the founder review |
| `phase` | The phase is P0 to P9, G, M1+, M2, or M3 |
| `question` | A question ID named in a row exists in a matrix's Open questions or in `open-questions.md` |
| `unmapped` | A `file:line` listed as unmapped is cited by no row; a section that says every Go test in scope is cited is true |
| `style` | No em dash, en dash, or emoji other than the four status marks, in any file of the directory |
| `phase-end` | Only with `-phase-end`: no row of that phase or an earlier one is missing or partial. The order is P0 to P8, G, P9, M1+, M2, M3 |
| `input` | The directory or a file cannot be read |

## Hides

How a markdown matrix is split into sections and tables, how a Test cell is read into
citations, and how Go files are parsed. Callers see problems, not the parser.

## Seams

None.

## Edges

Imports only the standard library (tests add testify). Nothing imports it except
`cmd/coveragecheck`. It reads files from disk and never touches a database or the network.

## Data

None. Inputs are the plan repo's `coverage/` directory, `v2/open-questions.md`, and its
CODEOWNERS file, plus `*_test.go` files under the Go source root.

## How it works

1. `Check` reads every `*.md` file in the coverage directory. `README.md` is the index,
   `conventions.md` supplies the prefix list, and every other file is a matrix.
2. Each matrix is split into `## ` sections (code fences are skipped). The Matrix table,
   Retired table, Summary, and Open questions bullets are parsed; structure problems become
   `Problem`s and never stop the other files.
3. Per-matrix checks run, then the cross-file checks: index, prefix ownership, question IDs,
   Unmapped sections, and CODEOWNERS.
4. Go files are parsed with `go/parser` on first use and cached. A covered row's citations are
   resolved to the enclosing test function; the test tree is scanned once for scenario IDs.
5. Problems are sorted and the `-skip` rules are dropped.

## Invariants and gotchas

- The check never edits a matrix. Fixing a row is a separate change.
- A row's Test cell is free text. A citation is `path:line` followed by a layer in parentheses;
  `planned:` and a `planned` layer mean the test does not exist yet; a layer of `sdk` or a
  `strait-dev/...` path is another repo and is not read. Several locations are separated by
  semicolons.
- The proof check accepts the row ID in the test function name (`func TestRUNS014_X` or
  `func TestRUNS_014`), in a string literal inside the function (a `t.Run` or table name), or, for a
  citation to a line of a package-level `var` table, in a literal on that line. The ID must
  not be followed by another digit.
- A partial row's reason is the text after its mark or a `gap:` note in the Test cell. A
  not-applicable row's reason is the text after its mark or the words "unreachable", "not
  reachable", or "not applicable" in one of its own cells.
- A matrix owns the prefix most of its rows use. It may also hold rows of a prefix that no
  file owns (`e2e-and-load.md` holds `LOAD` rows).
- Scenario IDs are only recognised for the prefixes in `conventions.md` and the matrices, and
  need exactly three digits followed by a non-digit, so text like `UTF-8` is never an ID.
- Test files under `testdata`, `vendor`, `node_modules`, and directories starting with `.` or
  `_` are not scanned for IDs.
- Percentages round half to even, as `recount.py` does, so both tools agree on x.5.
- A test file that does not parse is skipped by the ID scan and reported as unreadable by the
  proof check.

## Testing

Unit tests only, in the layout the matrix names: `parse_test.go`, `ids_test.go`,
`summary_test.go`, `index_test.go`, `proof_test.go`, `status_test.go`, `phase_test.go`,
`done_test.go`,
`questions_test.go`, `unmapped_test.go`, `style_test.go`, and `cli_test.go`. Each subtest name
starts with its row ID (`TOOL-040`, and so on). `fixture_test.go` renders a clean plan checkout
into a temp directory (matrices whose counts equal their rows, a README index, CODEOWNERS, and
a small Go tree); each test breaks one thing in it. The fixture prefixes (`ALPHA`, `BETA`,
`GAMMA`, `DELTA`) are not real prefixes, so scanning this repo never finds them as orphans.
The scenario ID prefix is `TOOL`.

## Changing it

A new check needs a rule name in `Rules`, a row in `tools.md`, a test that names the row, and
a line in the table above. A change to the matrix format (a column, a section, a status mark)
changes `parse.go` and `docs/coverage/conventions.md` together, and the fixture. A new phase
changes the `phases` map, `phaseOrder`, and ticket 14.
