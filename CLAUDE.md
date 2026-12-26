# Contributor Operating Guide

Rules for every contributor and agent session in this repository. `AGENTS.md` and `CLAUDE.md`
are byte-identical: edit both in the same change (the docs lint fails otherwise).

When instructions conflict, this order wins: (1) the direct user request, (2) this file,
(3) existing code patterns, (4) personal preference.

## 1. What Strait is

Strait is a job orchestration and workflow platform shipped as one Go binary (`apps/strait`,
module `strait`, Go version in `go.mod`) in a Bun and Turbo monorepo. It runs three kinds of work: jobs,
pipelines (a fixed graph of steps), and workflows (durable functions in the customer's own code). PostgreSQL is
the source of truth for run state, ownership, retries, saved steps and workers; a vendored and modified PgQue
snapshot is the ready-event log, claimed without row locks; Redis carries pub/sub, SSE and
caches. Strait never runs customer code: it POSTs to a customer HTTP endpoint or streams runs to
a customer worker over gRPC. The binary runs in `api`, `engine`, `gateway`, or `all` mode. The dashboard is
`apps/app`; the user docs (Mintlify) are `apps/docs`.

## 2. Strait v2 plan

Strait v2 work (any phase in `docs/v2/issues/14-phase-and-package-order.md`) starts from
`docs/v2/map.md`, follows `docs/v2/playbook.md`, and proves each change against its rows in
`docs/coverage/`. Where the v2 plan and this file disagree on a v2 change, the v2 ADRs win; this
file describes the code as it is today and changes as each phase lands. `docs/` is a link to the
plan repo: read it, never commit under it.

## 3. Where to read

Each line starts with the case that sends you there. Paths are under `apps/strait` unless
they start with `apps/` or `docs/`.

- Changing code in `internal/<module>` or `cmd/<binary>`: read its `README.md` first, and update
  it in the same pull request when its interface, data, seams, or gotchas change. Writing one:
  `docs/contributing/module-readme.md`.
- Naming a type, error, route, table, or doc page: use the words in the root `GLOSSARY.md`.
- Following a request or a run through the modules for the first time: the root
  `ARCHITECTURE.md`.
- Adding a module, an import between modules, or a mode, or finding where a feature lives:
  `docs/architecture/overview.md`.
- Changing what a mode runs, adding a loop with one owner, or sizing connection pools:
  `docs/architecture/services.md`.
- Moving a run between states, or touching retries, timeouts, or dead letters:
  `docs/architecture/run-lifecycle.md`. The move table lives in `internal/domain` and the
  models in `specs/` are checked against it.
- Changing a code-first workflow: its calls, step saves, waits, versions, cleanups, or the messages between Strait
  and a customer's code: `docs/architecture/workflows.md`, then `protocol/workflow/v1/README.md` for the messages.
- Reading or writing a tenant table, adding a table, or building a scope (`ProjectScope`,
  `SystemScope`, row level security, pools, the Record):
  `docs/architecture/data-and-tenancy.md`.
- Announcing a change, or touching the outbox, the relay, webhooks, notifications, log drains, the analytics
  export, the delivery pause or the webhook URL review: `docs/architecture/events-and-sinks.md`.
- Authentication, RBAC, request signing, secrets, or an outbound call to a customer address:
  `docs/architecture/security.md`.
- Usage meters, per-project limits, budgets, or admission: `docs/architecture/usage-and-limits.md`.
- Claiming rows, locking, or anything near a queue: `internal/skiplocklint/README.md`
  (the `SKIP LOCKED` ban) and `specs/rowclaim/README.md`.
- Changing code a model in `specs/` describes (find it by function name in `specs/*/README.md`):
  `specs/README.md`, then run `make specs`.
- Writing or fixing tests, or a test that kills a process: `docs/testing.md`, and
  `internal/crash/README.md` plus `internal/crashpoint/README.md` for crash tests.
- A change that claims a throughput, latency, or capacity effect: `docs/perf/capacity.md` and
  `test/loadtest/sysbench/ledger/README.md`.
- A new or renamed environment variable: `internal/config/README.md`.
- Changing a workflow, a CI label, or what a pull request runs: `apps/strait/docs/contributing/ci.md`.
- A user-facing behavior, route, or setting: the matching page under `apps/docs`, listed in
  `docs/architecture/overview.md#product-docs`.

## 4. Before you build

When a question about scope, schema, API contracts, business rules, or user-facing semantics is
still open after you read the docs and the nearest code, ask the user and wait. Keep each change
small and reversible, keep backward compatibility unless the user asks for the break, and put
unrelated refactors in their own pull request.

## 5. One build

`go build` is the only build: one edition, no build tags in the product (the crash harness and
test layers use tags). Usage meters and per-project limits come from config; pricing lives outside
the repo.

## 6. Local setup, migrations, releases

- Setting up locally or installing hooks: `apps/strait/docs/contributing/local-setup.md`.
- Writing a migration: `apps/strait/docs/contributing/migrations.md`.
- Adding or upgrading a dependency: `apps/strait/docs/contributing/dependencies.md`.
- Releasing, or touching tags or the changelog: `apps/strait/docs/contributing/releases.md`.

## 7. Validation commands

Run before pushing, from `apps/strait`:

```bash
go build ./...
go test ./...
go test -race ./...
golangci-lint run --timeout=10m ./...
make guards
```

`make guards` runs the checks that no test of the changed package reaches: route, lock and CI guards, import rules,
formatting, and dead code. Test every changed package whole before a push: a `-run` filter skips the test that
then fails in CI.

- Touching the database, queue, pipeline, workflow, scheduler, or pub/sub: also `go test -tags integration ./...`.
- Touching the run path, a kill point, or process lifecycle: also `go test -tags crash ./internal/crash/...`.
- Touching code a `specs/` model describes: also `make specs`.
- Touching `apps/docs`, `apps/strait/docs`, a `README.md`, `ARCHITECTURE.md`, `GLOSSARY.md`, or
  this file: also `cd apps/docs && bun run lint`.
- Touching a `README.md`, `ARCHITECTURE.md`, or `GLOSSARY.md`: also
  `go test -count=1 ./internal/docscheck/...`, which fails on a Go name or link they give that does
  not exist (uncached, because root files are outside the module).
- Touching TypeScript, JSON, or CSS: `bunx biome check .` and `bun run typecheck` from the repo root.
- Touching `.github/`: also `.github/scripts/actionlint.sh` and `zizmor .github` from the repo root,
  and `go test ./cmd/ciplan ./cmd/testtimings`.

CI runs lint and the unit tests a change reaches on each push to a pull request. A slow suite runs once, when its
label is added, so add it when the branch is ready to merge: `ci:test` (unit under the race detector),
`ci:integration`, `ci:e2e`, `ci:crash` (200 kills), `ci:load`, `ci:specs` (TLA+ models), `ci:full` (all of them, with
integration under the race detector, and fuzzing). A run starts at most 30 jobs, 7 for a push to a pull request: put
new work in an existing job. Branch
protection has to require only `ci-gate`, a GitHub setting the repository cannot show. A phase exit
runs the `Crash` workflow by hand, which defaults to 1,000 kills, and `Chaos`. Details:
`apps/strait/docs/contributing/ci.md`.

Lefthook is mandatory (`lefthook install`). The hooks scan for secrets, format, and check commit
messages; they never build, test, or lint Go, so run the commands above yourself. When a test,
lint, or hook fails, fix the cause: never skip it or bypass hooks with `--no-verify`.

## 8. Planning and implementation

For any non-trivial change, and always in plan mode, follow `docs/contributing/planning.md`: open
questions answered before the plan, a phased plan inline in the conversation, and each phase
validated with section 7 and committed before the next. Tests, docs, Huma route registration and
OpenAPI, and `.env.example` change in the same phase as the behavior they cover.

## 9. Engineering rules (non-negotiable)

1. **No ORM.** Raw SQL with `pgx/v5` patterns in `internal/store`.
2. **Scope every tenant read and write.** Store methods take a `store.ProjectScope` (or a narrower
   scope) built from the authenticated request. A request never holds a `SystemScope`. Row level
   security is the second fence, not the first.
3. **No `FOR UPDATE SKIP LOCKED`.** Ready work goes through PgQue; leases use the lock-free read,
   key-ordered lock, then check of `specs/rowclaim`. `internal/skiplocklint` fails the test run.
4. **One run state machine.** A run moves only along the table in `internal/domain`, fenced on its
   claim generation. Do not write a state by hand or add a move without its spec.
5. **Structured concurrency.** Use `github.com/leonardomso/tick`: `Run`, `Map` or `ForEach` for a
   fan-out, a `Scope` for loops that live in a struct, `pool.Pool` for independent background work,
   `guard` for retries, timeouts and breakers. Every goroutine has an owner that waits for it and
   reads its error. No hidden goroutines, no `go` statement and no `sync.WaitGroup.Go`:
   `internal/gostmtlint` fails the test run. Each pass of a loop runs in `telemetry.RunRecovered`.
   Tests start goroutines with `internal/testutil/tasks`.
6. **Errors.** Wrap with `%w` and a contextual message, and handle each error once.
7. **Go style.** Follow the Uber Go Style Guide for new and touched Go code unless it conflicts
   with this guide or local patterns: copy slices and maps at ownership boundaries, no pointers
   to interfaces, verify interface compliance for important adapters, contexts first, handle
   type assertion failures, field names in struct literals, zero-value mutexes as values, and a
   reason on every `nolint`. Prefer `samber/lo` where it reads better.
8. **Tests.** Use the `internal/testutil` helpers. `require` for setup and preconditions that must
   stop the test; `assert` for independent checks; `go-cmp` or `testutil.AssertEqual` for complex
   structures. Assert outcomes, not just "no error". New behavior gets tests; a bug fix gets a
   regression test named by its scenario ID (`docs/testing.md`).
9. **Reuse the worker patterns.** Don't fork dispatch logic from `internal/worker`.
10. **Migrations.** Never edit an applied migration. Ship `up` and `down` together; the linter
    and the up-down-up drill enforce the rest (`docs/contributing/migrations.md`).
11. **No emojis, and no em or en dashes.** Not in code, comments, logs, docs, commits, or pull
    request text. `internal/docscheck` fails on a new dash in any tracked file.
12. **Comments.** Explain invariants, security or operational boundaries, and non-obvious
    tradeoffs. No plan or phase history, no AI or tool attribution, no restating the next line.
    Test comments name the regression contract.
13. **Monitoring is load-bearing.** Keep traces, metrics, and logs in critical paths (worker,
    queue, pipeline, workflow, scheduler), and never put a tenant or run id on a metric label.
14. **Auth boundaries.** Never weaken auth, RBAC, SSRF guards (`internal/httputil`), the
    internal management secret flow, or the SDK JWT run-token flow.
15. **Graceful shutdown.** Don't change shutdown in ways that risk losing in-flight runs.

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

1. The commands in section 7 that apply pass.
2. Docs, OpenAPI, `.env.example`, and the touched module READMEs match the new behavior.
3. Migrations follow `docs/contributing/migrations.md`.
4. A summary says what changed, why, and how it was validated.

When in doubt, prefer established project patterns, ask early, and keep changes explicit and
verifiable.
