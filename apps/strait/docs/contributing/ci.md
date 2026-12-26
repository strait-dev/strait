# CI

Every pull request runs lint and the unit tests its change reaches. A slow suite runs once when a label
asks for it, and all of them run on the release pull request. Nothing runs on a schedule.

One workflow, [`ci.yml`](../../../../.github/workflows/ci.yml), does this. Its `plan` job runs
[`cmd/ciplan`](../../cmd/ciplan/README.md) to decide what the event needs, the other jobs call
the suite workflows, and the `ci-gate` job reports the result. **`ci-gate` is the only check to
require in branch protection.**

## Job budget

GitHub runs 20 jobs of the account at once, and every job pays for a runner start, a checkout and
a cache restore. So a run puts more work into each job instead of starting more jobs.

| Run | Jobs | Limit |
|---|---|---|
| A pull request, and every push to it, labeled or not | 7 | 7 |
| A push to `master` or `v2` | 9 | 30 |
| `ci:test` | 7 | 30 |
| `ci:integration` | 9 | 30 |
| `ci:e2e` | 9 | 30 |
| `ci:crash` | 13 | 30 |
| `ci:load` | 12 | 30 |
| `ci:specs` | 8 | 30 |
| `ci:full`, the release pull request, a manual full run | 27 | 30 |

The counts include `plan`, `ci-gate` and every matrix leg of every called workflow, for a change
that reaches every fast check. `cmd/ciplan` refuses to print a plan of more than 30 jobs, and a
test counts the jobs of each kind of run from the workflow files, so a new job or matrix leg means
changing the numbers there and here. Before adding a job, look for one with room.

A full run has 25 jobs after the plan, five more than run at once. `ci.yml` lists the long suites
first, then `specs`, and the fast checks last, so that `specs`, `static checks`, `golangci-lint`,
`build and vet` and `security` are the ones that wait; keep longer jobs above them.

Four workflows start by themselves outside `ci.yml` and this count: `Secret Scan` on every push of any
branch; `React Doctor` on a pull request, or a push to `master`, that touches `apps/app`,
`packages`, `doctor.config.ts`, `package.json` or `bun.lock`; `Release Please` on every push to
`master`; and `Publish Docker Images` on a `v*` tag.

## Fast checks

They run on every push to a pull request, which skips the ones whose files it does not touch, and aim
at under five minutes with warm caches.

A push to `master` or `v2` runs no test: its pull request passed. It runs `golangci-lint` and `build and
vet`, which also write the linter cache that pull requests restore, and the jobs that write the build
caches.

| Job | Check | Runs when the change touches |
|---|---|---|
| `static checks` | gitleaks, commitlint | anything in a pull request |
| | the scan of every tracked file, Markdown and workflows included, for the removed change feed and for a new em or en dash | anything |
| | actionlint, zizmor | `.github/` |
| | gofumpt, `go mod tidy -diff`, `depguardcheck`, the lint rule tests, `migrationlint`, the crash shard split and where crash tests live, OpenAPI parity, buf lint, the generated protocol code and `buf breaking` against the released protocol, nilaway, the tests of the load framework that need no running server, the guards | Go inputs: `apps/strait`, `packages/configs`, compose files, `.env.example`, `.env.selfhost.example`, the root `Makefile` and `packages/scripts/selfhost-init.sh`, but no `.md` file |
| | docs lint, and the repository checks of `internal/docscheck` (READMEs, links, service image and Go releases, dependency policy, specs) | any `.md` file, `apps/docs`, `apps/strait/docs`, or Go inputs |
| | Biome, manypkg, typecheck, knip, the high-severity dependency audit, dashboard build | the TypeScript workspaces |
| | `docker compose config` | compose files, `packages/configs` and `.env.selfhost.example` |
| | the `.trivyignore` expiry report, a warning | `ci:full` and the release pull request |
| `golangci-lint` | the whole module and, in parallel, the packages the `crash` tag changes, the load packages under their tags, and the `nolint` comments of the files the `integration` tag adds (no other linter reads those files) | Go inputs |
| `build and vet` | `go build` and `go vet` for every tag set, [`deadcode`](../../scripts/deadcode.sh) with its [allowlist](../../deadcode.allow), then `coveragecheck` against the private plan, printing no matrix text | Go inputs |
| `security` | govulncheck, gosec, license check. `golangci-lint` runs gosec too, on every Go change | `go.mod`, `go.sum` or the license script |
| `changed packages` | `go test` of the changed packages and their importers (no race detector, no containers) | a package with unit tests |

A change under `.github/` runs all of them. Markdown (`.md` and `.mdx`) alone starts no Go job,
and the docs checks read it, as does the repository scan, which runs on every pull request
whatever changed. The exceptions are the pages a unit test loads, which run that package
in `changed packages`: `apps/docs/concepts/webhooks.mdx` (`internal/webhook`),
`apps/docs/configuration/environment-variables.mdx` (`internal/config`),
[`architecture/overview.md`](../architecture/overview.md) (`internal/depguardcheck`), and this
page and [`testing.md`](../testing.md) (`cmd/ciplan`); and Markdown under a `testdata` folder,
which runs the package it belongs to. Other files a test reads that are no
source of its package, such as `apps/app`, `packages`, `lefthook.yml`, `specs` or `monitoring`,
are listed with their packages in [`packages.go`](../../cmd/ciplan/packages.go). A file of the
module that belongs to no package and is not listed there runs every unit test.

The checks of `security`, and all those of `static checks` but three, run at once
([`parallel.sh`](../../../../.github/scripts/parallel.sh)), each in its own log group, and the job
fails after all of them have reported. commitlint, zizmor and the `.trivyignore` report are steps
of their own in `static checks`: they run one after another once the others have finished, and
still run when one of those failed.

The guards are the unit tests that read the source or files of other packages, such as the store
test that lists every function opening a platform scope anywhere in the module. No import leads
from those files to the test, so `changed packages` would not run it when they change.
[`guards.go`](../../cmd/ciplan/guards.go) lists them, `ciplan guards` runs them by name, and a test
of `cmd/ciplan` fails when a test reads outside its package and is not listed there.

A change to a package that most of the module imports, such as `internal/domain`, is the slow
case: the linter and the build jobs read almost everything again.

## Models

The `specs` job checks every TLA+ model of [`specs/`](../../specs/README.md) with
`scripts/check-specs.sh`, and runs the `TestConform_*` tests, which compare recorded runs of the
real code with a model. The models take about 19 minutes, so the job runs for the label
`ci:specs` and in a full run only. A change to a model needs `make specs` or that label before it merges.
It is the only job with the model checker, which it installs at a fixed version and checksum.

## Labels

Add a label to run its suite once, on the pull request's current commit. A later push runs the fast
checks only, and cancels a suite that still runs, so add the label when the branch is ready to merge. To run
a suite again, remove its label and add it again; a run that a label starts runs the suites of every `ci:`
label the pull request has.

`ci-gate` then passes on a later push although the suite did not run on it. Whoever merges decides
whether what changed since needs the suite again.

| Label | Runs |
|---|---|
| `ci:test` | the whole unit suite, once, with the race detector and coverage |
| `ci:integration` | the integration suite, and the API tests that run as the application role again through PgBouncer (`scripts/pooler-tests.sh`, a step of the shard that holds `internal/rest`) |
| `ci:e2e` | the Playwright suite in two shards, and the dashboard image build and smoke test |
| `ci:crash` | the crash suite at 200 kills, but for the [shards with their own count](../testing.md#in-ci) |
| `ci:load` | the Vegeta tests, the quick validation, the `internal/e2e` load tests, and the quick P0 baseline |
| `ci:specs` | every TLA+ model and the `TestConform_*` tests |
| `ci:full` | all of the above, with the integration suite under the race detector instead of the plain one, every fuzz test for up to 30 s, every model, the production-lease crash shard, and the `.trivyignore` expiry report |

Removing a label starts nothing. When the integration suite runs, race or
not, it already runs the `internal/e2e` load tests, so the load jobs skip them.

## Runs by hand

From the Actions tab:

- `CI` runs the fast checks on any branch, with an optional suite. Its gate is named
  `ci-gate-manual`, so it never stands in for the required check.
- `Crash` runs the crash suite at 1,000 kills (shards with their own count keep it), strict, with
  the production-lease shard: the bar a phase exit has to meet.
- `Load Tests`, `P0 Baseline` (full tier), `Chaos`, `E2E`, `Security`, `Secret Scan`, and
  `.trivyignore expiration` run on their own.

`Chaos` stays manual: no label, pull request or release starts it. A phase exit runs it and `Crash`
([checklist](../testing.md#phase-exit-checklist)).

GitHub offers a manual run only for a workflow that exists on the default branch.

## The release pull request

release-please opens it as a draft. A draft release pull request runs nothing and fails
`ci-gate`, so it cannot merge. Mark it ready for review to run the full suite. After every push to
`master` the `Release Please` workflow returns it to draft and updates its branch. See
[releases.md](releases.md).

## How ci-gate decides

`ci-gate` runs whatever happened before it and passes only when the plan succeeded, every
planned job succeeded, and no other job failed. A planned job that was skipped or cancelled
fails it.

Only a pull request run reports a check named `ci-gate`. A push names it `ci-gate-push` and a
manual run `ci-gate-manual`, so neither stands in for the required check.

A label that does not start with `ci:` starts no checks, and neither does a draft change on an
ordinary pull request or an edit of its title or description. Those runs report `ci-gate-ignored`
and cancel nothing, so the commit keeps its `ci-gate` result. A change of base branch, which GitHub
sends as an edit too, changes the merge commit, so it runs the checks again.

A new job in `ci.yml` needs a key in `cmd/ciplan` and a line in the `needs` of `ci-gate`. A test
fails otherwise.

The `plan` job runs the default branch's `cmd/ciplan` and `cmd/testtimings` (and its crash shard
and timing files), and `ci-gate` checks out the default branch, so a pull request cannot rewrite
the planner or the gate that decides whether it passed. `Publish Docker Images` does the same for
its release check. Pull request runs receive neither `TURBO_TOKEN` nor `V2_PLAN_TOKEN`; a push or
manual run on a trusted branch does.

## Shards and timings

The number of jobs of each suite is fixed; what changes with the code is how long they take.

- **Integration**: `cmd/testtimings plan` packs the packages into two shards, and three with the
  race detector, by the times in `.github/test-timings.json`. A shard tests two packages at once
  (`go test -p 2`), so a test must not touch state another package sees: flush only its own Redis
  database, filter `pg_stat_activity` by its own database. Measure again with the commands in
  [`cmd/testtimings`](../../cmd/testtimings/README.md) when a shard runs long.
- **Crash**: `.github/crash-shards.json` names the tests of each shard, the `seconds` they took
  alone on 4 cores at 200 kills, and the `job` that runs it. A job runs two shards at once, each
  with its own containers. A test fails when the shards of a job plan more than 12 minutes; move
  or split one. The crash workflow fails when a test is in no shard or in two
  (`scripts/crash-shards.sh check ../../.github/crash-shards.json`).
- **Load**: the Vegeta tests attack for a fixed time, so four jobs each run two lanes at once. The
  lanes are the `-run` patterns in `loadtest.yml`; a test fails when an attack test is in none or
  in two. The capacity checks measure latency and throughput, so they have a job to themselves and
  run one after another.
- **Fuzz**: three jobs, four targets at once with one fuzzing worker each, up to 30 s a target. `cmd/ciplan`
  deals the targets out, and gives each less time rather than let a job fuzz for more than ten
  minutes. A job links each of its packages once, and every target of a package runs from that
  test binary. The ten minutes count fuzzing only: the links and the start of each target come on
  top, so a new target still makes its job a little longer. A new fuzz test needs no change.

## Caches and images

The [`setup-go`](../../../../.github/actions/setup-go/action.yml) action restores the module cache
and one build cache per kind of build (`default`, `race`, `integration`, `crash`, `fuzz`). Only pushes to
`master` and `v2` save them, so a pull request restores its base's build output and cannot
replace it. A build cache key names `go.mod`, `go.sum` and the UTC day: the first push of a day
writes it and later ones build nothing, because the repository holds 10 GB of caches. The linter
keeps its own cache, keyed the same way, saved by any run that finds no cache of that day and
restored from the newest one, because a cold lint of the module takes more than the fast checks
have.

The workflows name the Postgres and Redis releases in one place,
[`service-images`](../../../../.github/actions/service-images/action.yml). The same releases, and
those of the other services, are also pinned in:

- `docker-compose.base.yml`, `docker-compose.selfhost.yml` and `apps/strait/docker-compose.yml`
- `apps/strait/internal/testutil` (`testdb.go`, `testredis.go`, `testclickhouse.go`,
  `testpooler.go`)
- the chaos stack (`apps/strait/Makefile` and `apps/strait/internal/loadtest/chaos.go`),
  `apps/strait/test/loadtest/sysbench/stack.go` and `apps/strait/monitoring/grafana/smoke.sh`
- `apps/app/scripts/dogfood-local.mjs`, `apps/docs/guides/self-hosting.mdx` and
  `apps/strait/cmd/strait/compose_contract_test.go`

`TestTOOL057_ServiceImagesMatchEverywhere` in
[`services_test.go`](../../internal/docscheck/services_test.go) holds the release of each image and
fails when any of these differs. To upgrade one, change its release there first.

## Repository settings

These live on GitHub, not in the repository, so nothing here shows that they are in place. CI needs
an administrator to set them:

- In the branch protection of `master` and `v2`, require one status check, `ci-gate`, from GitHub
  Actions. Require it only once the branch holds `ci.yml`: before that nothing reports the check and
  every pull request waits for it.
- Create the labels `ci:test`, `ci:integration`, `ci:e2e`, `ci:crash`, `ci:load`, `ci:specs`, and `ci:full`.
- Optionally, set the secret `V2_PLAN_TOKEN` to a token that can read the private plan repository,
  for `coveragecheck`. Without it `build and vet` only warns, and a maintainer runs `coveragecheck`
  before a push.
- Optionally, set `TURBO_TOKEN`, with the variables `TURBO_TEAM` and `TURBO_API`, to turn on the
  Turbo remote cache.

## Check a workflow change

From the repository root:

```bash
.github/scripts/actionlint.sh   # needs actionlint 1.7.12 on PATH
zizmor .github
cd apps/strait && go test ./cmd/ciplan ./cmd/testtimings
```

Workflows and actions refer to files of this repository as `$/path`, which zizmor asks for.
actionlint does not read that form yet, so the script checks a copy that says `./`.
