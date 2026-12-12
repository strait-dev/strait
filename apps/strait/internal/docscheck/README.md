# docscheck

The repository checks. Its code owns four rules: every Go package under `apps/strait/internal/`
has a `README.md`, and one directly under it follows the module template in
[module-readme.md](../../docs/contributing/module-readme.md); the Go names the READMEs and the
root documents give exist; their relative links resolve; and no file gains an en or em dash. Its tests also hold the dependency
policy, the spec index, one release per service image and one Go release (see
[dependencies.md](../../docs/contributing/dependencies.md)). No product code imports it; it runs
as part of `go test ./...` and in the docs workflow.

## Interface

- `TemplateHeadings`: the second-level headings of the template, in order. It must match the
  template block in `module-readme.md`; the two are kept by hand.
- `Packages(dir)`: the directories directly under `dir` that hold Go code anywhere in their
  tree. `GoPackages(dir)`: every directory at any depth that holds a Go file itself. Both skip
  `.`, `_`, and `testdata` directories, as the go tool does.
- `CheckREADME(pkg, content)`: one message per way a README breaks the template. A line over
  1 MiB makes it return the single message "cannot read the README" instead of silently
  skipping the headings after that line.
- `NewIndex(moduleDir, repoDir)` reads the Go names of the module and the file and alert names
  of the repository. `Index.CheckSymbols(content)` reports the names a document gives that are
  in neither.
- `CheckLinks(path, content)`: the relative links of the document at `path` that name a missing
  file or Markdown heading.
- `CountDashes(name, content)` counts the en and em dashes of a file, and `CheckDashes(found, allowed)`
  reports each file that has more than it may, or fewer, so the allowed numbers only go down.

## Hides

How Markdown is read and how a name is resolved.

## Seams

None.

## Edges

Imports only the standard library and, in tests, testify. Nothing imports it.

## Data

None. It reads Markdown, Go and YAML files of the repository from disk; `make freshness` also
reads the module proxy.

## How it works

1. `TestModuleREADMEs` runs `CheckREADME` on each package `Packages` finds.
2. `TestTOOL060_ReadmesMatchTheCode` requires a `README.md` titled after each package
   `GoPackages` finds.
3. It then runs `CheckSymbols` and `CheckLinks` over the READMEs under `internal/` and `cmd/`,
   `apps/strait/README.md`, and the root `README.md`, `ARCHITECTURE.md` and `GLOSSARY.md`.
4. `TestNoFileGainsADash` reads every file git tracks and holds it to `dashesLeft`. Release notes and
   applied migrations are left alone. It is a repository guard (`cmd/ciplan`), so it runs on every
   change, whatever files the change touches.

## Invariants and gotchas

- A backticked span is checked when it reads as a Go name: a name or dotted chain, with an
  optional call or wildcard, that mixes upper and lower case. A column, a state, an environment
  variable or a header is not checked, and neither is a wholly lower case name.
- A name is looked up in the whole module, not the package the README documents, so the check
  finds a removed or renamed name, not a name in the wrong place.
- A name from another repository or tool fails. Write it without backticks.
- Go's test cache does not see files outside `apps/strait`, so run it with `-count=1` after a
  root document changes.
- The allowlist `undocumented` in `readme_test.go` only shrinks: listing a package whose README
  passes, or one that no longer exists, fails.
- Template headings may have extra headings between them; only their order is checked, and the
  first heading of any level must be `# <package name>`.
- The image check reads compose files, `.github/`, the Makefile, shell scripts, Dockerfiles and
  testcontainers calls. A new way to start a container needs a case in `startedImages`.
- The checks for the latest Go and module releases skip unless `STRAIT_CHECK_LATEST=1`, so a
  release published elsewhere cannot fail an unrelated change.

## Testing

Unit tests only, no fakes: table tests over temporary trees for each function, and the two
checks against the real tree. `specs_test.go` and `dependency_policy_test.go` hold other
repository checks. Scenario ID prefix: `TOOL`.

## Changing it

A change to the template changes `TemplateHeadings`, the template block in
`apps/strait/docs/contributing/module-readme.md`, and every README that already passes. A new
root document joins the list in `references_test.go` and the paths of
`readers` in `apps/strait/cmd/ciplan/packages.go`.
