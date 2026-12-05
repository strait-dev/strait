# Module README

Every package directly under `apps/strait/internal/` gets a `README.md` that says what the code
cannot: why the module is shaped the way it is, what it hides, and what breaks if you change it.
Words come from the [glossary](../glossary.md), including the code words module, interface,
implementation, seam, adapter, and depth.

## Template

Use these headings, in this order. Shared packages (`domain`, `store`, `crypto`, `config`,
`telemetry`, `testutil`, `httputil`) use the same template and may write "None." under a
heading that does not apply. Extra `###` subheadings are fine.

```markdown
# <package name>

One paragraph in glossary words: what this module owns and which modules call it.

## Interface
The exported Go interfaces and their methods, the typed errors, and every fact a caller must
know that the types do not say: invariants, ordering, required config, performance limits.

## Hides
What callers never need to know, and so never depend on.

## Seams
Each seam, its adapters, and whether it is real (two or more adapters) or hypothetical.

## Edges
Packages this one imports and packages that import it.

## Data
The tables this module owns and what it reads from other modules.

## How it works
The main flow, in a few numbered steps. A diagram only when the flow branches.

## Invariants and gotchas
The rules the code relies on and the reasons behind non-obvious choices.

## Testing
The fakes at each seam, the test layers used, and the scenario ID prefix (for example RUNS).

## Changing it
What else must change with an interface change: callers, this README, OpenAPI, the glossary.
```

## Writing one

- Cache only what the code cannot tell. `go doc` lists functions and files; the README holds
  the reasons, invariants, and gotchas no signature says.
- Present tense, describing the code as it is now. Plans and history belong in commits and
  pull requests.
- Aim under 200 lines. A flow that crosses modules goes in `apps/strait/docs/architecture/`,
  and the README points to it.
- A word the glossary lacks goes into `apps/strait/docs/glossary.md` in the same pull request.

## The check

`internal/docscheck` fails `go test ./...` when a package has no `README.md`, its first line
is not `# <package name>`, or a template heading is missing or out of order. Packages written
before this check sit on an allowlist in `internal/docscheck/readme_test.go`.

1. Write the README for the package you are changing.
2. Remove the package from the allowlist in the same pull request. The check fails while a
   package with a passing README stays listed.
3. Run the check and the docs lint:

   ```bash
   cd apps/strait && go test ./internal/docscheck/...
   cd apps/docs && bun run lint
   ```

Done when both commands pass.
