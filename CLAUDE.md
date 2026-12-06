# Contributor Operating Guide

Rules for every contributor and agent session in this repository. `AGENTS.md` and `CLAUDE.md`
are byte-identical: edit both in the same change (the docs lint fails otherwise).

When instructions conflict, this order wins: (1) the direct user request, (2) this file,
(3) existing code patterns, (4) personal preference.

## 1. What Strait is

Strait is a job orchestration and workflow platform shipped as one Go binary (`apps/strait`,
module `strait`, Go version in `go.mod`) in a Bun and Turbo monorepo. PostgreSQL is the source
of truth, a vendored and modified PgQue snapshot is the ready-event log, and Redis carries
pub/sub and SSE. Strait never runs customer code: it POSTs to a customer HTTP endpoint or
streams runs to a customer worker over gRPC. The binary runs in `api`, `worker`, or `all` mode.
The dashboard is `apps/app`; the user docs (Mintlify) are `apps/docs`.

## 2. Strait v2 plan

Strait v2 work (any phase in `docs/v2/issues/14-phase-and-package-order.md`) starts from
`docs/v2/map.md`, follows `docs/v2/playbook.md`, and proves each change against its rows in
`docs/coverage/`. Where the v2 plan and this file disagree on a v2 change, the v2 ADRs win; this
file describes the code as it is today and changes as each phase lands.

## 3. Where to read

Each line starts with the case that sends you there.

- Changing code in `apps/strait/internal/<module>`: read that module's `README.md` first, and
  update it in the same pull request when its interface, data, seams, or gotchas change.
- Writing a module `README.md`: follow `apps/strait/docs/contributing/module-readme.md`.
- Naming a type, error, route, table, or doc page: use the words in
  `apps/strait/docs/glossary.md`.
- Adding a module, an import between modules, or a mode, or finding where a feature lives:
  read `apps/strait/docs/architecture/overview.md`.
- Writing or fixing tests: read `apps/strait/docs/testing.md`.

## 4. Before you build

- Read the relevant docs and the nearest code first. When a question about scope, schema, API
  contracts, business rules, or user-facing semantics is still open, ask the user and wait.
- Follow existing package boundaries and naming. Keep each change small, focused, and
  reversible; unrelated refactors go in their own pull request.
- Keep backward compatibility unless the user asks for the break.

## 5. One build

Strait has one edition and one build: `go build` is the only build, with no build tags. Usage
meters and per-project limits come from config; pricing lives outside the repo (Autumn).
Details: `apps/strait/docs/architecture/overview.md` and
`apps/strait/docs/architecture/usage-and-limits.md`.

## 6. Local setup, migrations, releases

- Setting up locally or installing hooks: `apps/strait/docs/contributing/local-setup.md`.
- Writing a migration: `apps/strait/docs/contributing/migrations.md`.
- Adding or upgrading a dependency: `apps/strait/docs/contributing/dependencies.md`.
- Releasing, or touching tags or the changelog: `apps/strait/docs/contributing/releases.md`.

## 7. Validation commands

Run before pushing:

```bash
cd apps/strait && go build ./...
cd apps/strait && go test ./...
cd apps/strait && go test -race ./...
cd apps/strait && golangci-lint run --timeout=10m ./...
```

- Touching the database, queue, workflow, scheduler, or pub/sub: also
  `cd apps/strait && go test -tags integration ./...`.
- Touching `apps/docs`, `apps/strait/docs`, a module `README.md`, or this file: also
  `cd apps/docs && bun run lint`.

Lefthook is mandatory (`lefthook install`). The hooks scan for secrets, format, and check
commit messages; they never build, test, or lint Go, so run the commands above yourself. When a
test, lint, or hook fails, fix the cause: never skip it or bypass hooks with `--no-verify`.

## 8. Planning and implementation

For any non-trivial change, and always in plan mode, follow
`apps/strait/docs/contributing/planning.md`: open questions answered before the plan, a phased
plan inline in the conversation, and each phase validated with section 7 and committed before
the next. Tests, docs, Huma route registration and OpenAPI, and `.env.example` change in the
same phase as the behavior they cover.

## 9. Engineering rules (non-negotiable)

1. **No ORM.** Raw SQL with `pgx/v5` patterns in `internal/store`.
2. **Structured concurrency.** Use `sourcegraph/conc` and `alitto/pond/v2`. No casual
   goroutine fan-out.
3. **Errors.** Wrap with `%w` and a contextual message. Use `samber/oops` for stack traces in
   critical paths.
4. **Helpers.** Prefer `samber/lo` where it improves readability.
5. **Go style baseline.** Follow the Uber Go Style Guide for new and touched Go code unless it
   conflicts with this guide or local patterns: copy slices and maps at ownership boundaries, no
   pointers to interfaces, verify interface compliance for important adapters, contexts first,
   handle errors once, handle type assertion failures, no hidden goroutines, explicit returns,
   field names in struct literals, zero-value mutexes as values, and a reason on every `nolint`.
6. **Tests.** Use the `internal/testutil` helpers. `require` for setup and preconditions that
   must stop the test; `assert` for independent checks; `go-cmp` or `testutil.AssertEqual` for
   complex structs, slices, and maps. Assert meaningful outcomes, not just "no error". New
   behavior gets tests; a bug fix gets a regression test.
7. **Worker and pool consistency.** Reuse the patterns in `internal/worker`. Don't fork
   dispatch logic.
8. **No emojis.** Not in code, comments, logs, docs, commits, or pull request text.
9. **Comments.** Explain invariants, security or operational boundaries, and non-obvious
   tradeoffs. No plan or phase history, no AI or tool attribution, no restating the next line.
   Test comments name the regression contract, not the implementation history.
10. **Monitoring is load-bearing.** Keep traces, metrics, and logs in critical paths (worker,
    queue, workflow, scheduler).
11. **Auth boundaries.** Never weaken auth, RBAC, SSRF guards, the internal management secret
    flow, or the SDK JWT run-token flow.
12. **Graceful shutdown.** Don't change shutdown in ways that risk losing in-flight jobs.

## 10. Commits and pull requests

- **Conventional Commits**: `type(scope): summary`, lowercase type, imperative summary, scope
  when it helps. Types: `feat`, `fix`, `docs`, `test`, `refactor`, `perf`, `build`, `ci`,
  `chore`, `revert`, `style`. commitlint (`.commitlintrc.json`) enforces this in CI and in the
  `commit-msg` hook.
- **Breaking changes**: add `!` after the type and a `BREAKING CHANGE:` footer, separated from
  the body by a blank line, that says what callers must change.
- **Release notes body**: for `feat`, `fix`, `perf`, and breaking changes whose subject is not
  already a clear user-facing summary, write one to three sentences of prose in the squash
  commit body (the "Release notes" section of `.github/pull_request_template.md`).
  release-please puts it in the changelog. Skip it for refactors, internal infrastructure,
  test-only changes, and dependency bumps.
- **No AI attribution**: no `Co-Authored-By` lines, no "Generated with" lines, anywhere. Name
  the change specifically; a message like `update` or `fix stuff` fails review.
- **Pull request description**: Summary, Why, What changed (grouped by area), Validation (the
  exact commands and their results), Tests added or updated and why, Docs, OpenAPI, and env
  impact (or "none"), Risks and follow-ups. Validation lists commands or claims nothing; every
  section is specific to this change.

## 11. Definition of done

A change is done when:

1. The build, test, and lint commands in section 7 pass, with the integration and docs lint
   steps when they apply.
2. Docs, OpenAPI, `.env.example`, and the touched module READMEs match the new behavior.
3. Migrations follow `apps/strait/docs/contributing/migrations.md`.
4. A summary says what changed, why, and how it was validated.

When in doubt, prefer established project patterns, ask early, and keep changes explicit and
verifiable.
