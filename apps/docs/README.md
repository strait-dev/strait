# apps/docs

Mintlify documentation site for Strait (docs.strait.dev).

## Purpose

The source of truth is the `.mdx` files in this directory plus the navigation tree in `docs.json`. A page that exists on disk but is not listed in `docs.json` is an orphan and fails the linter.

## Usage

```bash
bun run --cwd apps/docs dev
```

This runs `mintlify dev` on port 3001 for a local preview with hot reload.

`build` is a deliberate no-op (`echo 'Mintlify builds are handled by the Mintlify platform'`) because Mintlify's hosted platform builds and deploys the site directly from the repository; there is no local build artifact to produce. `typecheck` is a no-op for the same reason: there is nothing to type-check in a Mintlify docs project.

## Scripts

| Script | What it does | When to run it |
|---|---|---|
| `generate:openapi` | Regenerates `api-reference/openapi.json`, the OpenAPI file the API reference and playground read, from the server's Huma spec. The same command by hand: `cd apps/strait && go run ./scripts/dump-openapi ../docs/api-reference/openapi.json`. A Go test (`TestCommittedOpenAPISpecMatchesServer` in `apps/strait/scripts/dump-openapi`) fails when the committed file differs from what the server generates. | After any change to an HTTP route, field, or operation in `apps/strait/internal/rest`. |
| `generate:api-fields` | Runs `scripts/generate-api-field-tables.mjs` to regenerate `api-reference/generated-fields.mdx` from the Huma route and operation definitions in `apps/strait`. | After adding or changing an HTTP route, field, or operation in `apps/strait/internal/rest`. |
| `check:api-fields` | Runs the same generator with `--check` and fails if the checked-in `generated-fields.mdx` is out of date. | In CI, or locally before committing API changes. |
| `coverage` | Runs `scripts/report-docs-coverage.mjs`, which cross-references the Huma route registry against `api-reference`, `concepts`, and `guides` to report undocumented operations. | When auditing doc coverage after a batch of API changes. |
| `check:openapi` | Runs `scripts/check-openapi-breaking.mjs`, which refuses a breaking change of the OpenAPI files. See [Breaking changes](#breaking-changes). | Part of `lint`. Run it alone after a change of a route. |
| `openapi:baseline` | Runs the same script with `--write`, which saves the OpenAPI files as the new baseline. | When you add to the API, and for a wanted break: see [Breaking changes](#breaking-changes). |
| `test` | Runs the tests of `check:openapi`, one for each kind of break. | Part of `lint`. Run it alone after a change of that script. |
| `generate:llms` | Runs `scripts/generate-llms.mjs` to write `llms.txt` and `llms-full.txt`, the indexes that agents read, at the repository root and in `apps/app/public`, from `docs.json` and the frontmatter of the pages. | After adding, renaming or removing a page, or changing its title or description. |
| `check:llms` | Runs the same generator with `--check` and fails if a file is out of date. | `lint` runs it. |
| `lint` | Runs `check:llms`, `check:openapi`, `test` and `scripts/lint-docs.mjs`, the docs consistency linter. Enforces frontmatter (`title` and `description` on every page), no em-dash or en-dash characters (house style uses ASCII hyphens), every opening code fence has a language tag, internal links and anchors resolve, example hosts are normalized, and no orphan pages (every `.mdx` file is referenced in `docs.json`). It refuses routes that the server does not have, and old paths and words (`OLD_WORDS` in the script). It also checks several other invariants against the Go source, listed in the script's own header comment. | Before every commit that touches `apps/docs`; CI enforces it via `.github/workflows/docs.yml`. |
| `typecheck` | No-op (`echo 'No typecheck needed for Mintlify docs'`). | Never needs to be run; kept only so the script exists for turbo/CI tooling that expects it. |

## Breaking changes

`check:openapi` compares each `openapi*.json` of `api-reference/` with the file of the same name in `scripts/openapi-baseline/`, so a second file such as the one of `/v2/instance` is checked as soon as it is there. A file without a baseline is not checked: the check passes and says so.

A change is a break when a client that was right before can fail after it:

| Part | What breaks |
|---|---|
| Operation | The path, the method or the operation id is gone or has another name |
| Permission | A caller who was let in before needs more, or must sign in another way. A rule in words that changed is also refused, so that a person reads it |
| Request | A parameter, a field, an enum value, a choice or a content type is gone. Something is now required. A type, a format, a pattern or a limit takes less. Fields without a name are refused |
| Answer | A status, a field, a header or a content type is gone. A good status is new. A field has another type or format, can be null or can be missing |

New paths, optional fields and parameters, new fields and new enum values of an answer, new error statuses and new texts pass.

The baseline holds the files without their texts. Save it again with each addition, because what is not in the baseline is not protected:

```bash
bun run --cwd apps/docs openapi:baseline
```

To take a wanted break:

1. Run `check:openapi` and read every line. Each one is something a client must change.
2. Run `openapi:baseline`. It prints the same lines and saves the new baseline.
3. Commit the baseline in the same pull request as the change, with `!` in the title and a `BREAKING CHANGE:` footer that says what callers must change.

## Structure

| Directory | Contents |
|---|---|
| `api-reference/` | REST API reference pages, including the generated `generated-fields.mdx` and the generated `openapi.json` |
| `cli/` | Strait CLI reference (overview, API keys) |
| `compare/` | Comparisons against message queues, cron, workflow engines, and when not to use Strait |
| `concepts/` | Core platform concepts: jobs, runs, pipelines, retries, webhooks, and related |
| `configuration/` | Environment variable reference |
| `development/` | The checklist for the notes of a release |
| `examples/` | Runnable snippets and request payload examples used by the linter's fixture checks |
| `guides/` | Task-oriented how-to guides (authentication, self-host backup/restore, troubleshooting, and related) |
| `images/` | Static images referenced by pages and `docs.json` metadata |
| `integrations/` | Third-party integration pages |
| `logo/` | Site logo assets referenced by `docs.json` |
| `operations/` | Incident-response and operational runbooks |
| `sdks/` | The TypeScript SDK pages, and one page for other languages |
| `scripts/` | The generator and checker scripts described above |
| `tutorials/` | Longer end-to-end tutorials |
| `use-cases/` | Use-case-focused landing pages |

## Contributing

Every new `.mdx` page must be added to a `pages` array in `docs.json`, or `bun run --cwd apps/docs lint` flags it as an orphan page. Every page needs a frontmatter block with at least `title` and `description`.

For the full contributor workflow (validation commands, commit conventions, engineering rules), see the root [CLAUDE.md](../../CLAUDE.md) / [AGENTS.md](../../AGENTS.md) contributor guide rather than duplicating it here.

## Validation

```bash
bun run --cwd apps/docs lint
```
