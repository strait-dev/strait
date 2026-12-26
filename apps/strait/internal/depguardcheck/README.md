# depguardcheck

The source of the import rules between the server's packages. It generates the `depguard`
block of `.golangci.yml`, keeps the allow-list of imports that break the rules today, and
checks the source tree against both. Nothing in the server imports it; `cmd/depguardcheck`
runs it, golangci-lint enforces the generated block, and its tests run in CI. The table of
allowed edges that people read is in [overview.md](../../docs/architecture/overview.md).

## Interface

- `Table() []TableRow`: the allowed edges between modules.
- `Units() []Unit`: one rule per module, shared package, current package, and tool.
  `Unit.Permits(importPath)` says whether the rules alone allow an import.
- `ExemptDirs()`, `Exempt(file)`: what no rule applies to. `WiringFiles()`: the files of
  `cmd/strait` that may use the store and the database driver.
- `LoadAllowList`, `ParseAllowList`: the `Edge` list from `allowlist.txt`.
- `Generate(units, edges)`, `Block`, `ReplaceBlock`: the YAML block between the
  `depguard:begin` and `depguard:end` markers. `ErrNoBlock` when the markers are gone.
- `Check(root, units, edges)`, `CheckConfig(config, units, edges)`: the findings.
- `Run(args, stdout, stderr) int`: the command. Flags `-root` (default `.`) and `-write`.
  Exit 0 clean, 1 findings, 2 when something cannot be read.

```bash
cd apps/strait && go run ./cmd/depguardcheck          # check
cd apps/strait && go run ./cmd/depguardcheck -write   # regenerate .golangci.yml
```

## Hides

How a rule is written in depguard's `lax` list mode: everything under `strait/` and the
database driver is denied, and each allowed import is a longer `allow` entry that wins.

## Seams

None.

## Edges

Imports only the standard library (tests add testify). Imported by `cmd/depguardcheck`.

## Data

None. It reads Go files, `allowlist.txt`, and `.golangci.yml`.

## How it works

1. A unit covers a directory. The deepest unit wins, so `internal/rules/loader` has its own rule
   inside `internal/rules`.
2. A module may import what its table row names plus the shared packages. `rules` is pure and
   keeps only `domain` and `errors`; `internal/rules/loader` is the adapter that reads tables.
3. A current package (one no module owns yet) may import the shared packages; every other
   internal import, and every driver import outside the store, is a line in `allowlist.txt`.
4. `Generate` writes the units and the allow-list into `.golangci.yml`.
5. `Check` parses every non-test Go file under `cmd/` and `internal/` and reports forbidden
   imports, packages with no rule, SQL in `cmd/strait`, and allow-list lines that no import
   uses any more.

## Invariants and gotchas

- The allow-list only shrinks. `testdata/allowlist.start` is the list as first written, and a
  line that is not in it fails the test. A new edge between modules is a change to `Table`
  and to the overview.
- Edit the Go code or the allow-list, never the generated block.
- depguard matches only the entry that sorts just before an import, so keep `allow` entries
  exact (`$`) or ending in `/`.
- A package under `internal/` that no unit covers fails twice: the Go check reports it, and
  the `unlisted-package` rule fails the lint once it imports anything.
- depguard cannot ban a function. Clock reads in `rules` and unguarded HTTP helpers are
  `forbidigo` patterns in `.golangci.yml`, outside the generated block.

## Testing

Unit tests only. The fixtures in `fixture_test.go` write a small module named `strait` into a
temp directory; the Go check runs on it directly, and golangci-lint runs on it with the real
`.golangci.yml`. The golangci-lint cases are skipped when the binary is not installed. The
scenario ID prefix is `TOOL`.

## Changing it

A new module or edge changes `Table`, the overview's allowed edges table, and the generated
block, in one pull request. Moving code off an allow-list line removes the line and
regenerates the block.
