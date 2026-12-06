# docscheck

The docs CI check. It owns one rule: every package directly under `apps/strait/internal/` has
a `README.md` that follows the module template in
[module-readme.md](../../docs/contributing/module-readme.md). No product code imports it; it
runs as part of `go test ./...`.

## Interface

- `TemplateHeadings`: the second-level headings of the template, in order. It must match the
  template block in `module-readme.md`; the two are kept by hand.
- `Packages(internalDir) ([]string, error)`: the directories under `internalDir` that hold Go
  code anywhere in their tree, sorted. It skips `.`, `_`, and `testdata` directories, as the
  go tool does.
- `CheckREADME(pkg, content) []string`: one message per problem; empty means the README
  passes. A line over 1 MiB makes it return the single message "cannot read the README"
  instead of silently skipping the headings after that line.

## Hides

How headings are parsed: fenced code blocks (backticks or tildes, closed only by a fence of the
same character at least as long) are skipped, and only `## ` lines count as template headings.

## Seams

None.

## Edges

Imports only the standard library and, in tests, testify. Nothing imports it.

## Data

None. It reads `README.md` files from disk.

## How it works

1. `TestModuleREADMEs` lists the packages under `internal/` with `Packages`.
2. For each package it reads `README.md` and runs `CheckREADME`.
3. A package on the `undocumented` allowlist in `readme_test.go` must still fail the check; a
   package off the list must pass it.
4. Every allowlist entry must still be a package.

## Invariants and gotchas

- The allowlist only shrinks. Listing a package whose README passes, or one that no longer
  exists, fails the test, so the pull request that documents or deletes a package also edits
  the list.
- Template headings may have extra headings between them (a `## Errors` section, `###`
  subheadings); only the order of the template headings is checked.
- The first heading of any level must be `# <package name>`, so a README that opens with a
  badge or a `##` heading fails.
- The test finds `internal/` as `..` from its own directory, which holds because `go test` runs
  each package in its source directory.

## Testing

Unit tests only, no fakes: table tests for `CheckREADME`, a temp directory tree for
`Packages`, and `TestModuleREADMEs` against the real tree.

## Changing it

A change to the template changes `TemplateHeadings`, the template block in
`apps/strait/docs/contributing/module-readme.md`, and every README that already passes.
