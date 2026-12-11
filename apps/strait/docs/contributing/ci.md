# CI

Every pull request runs fast checks. The slow suites run when a label asks for them, and all of
them run on the release pull request. Nothing runs on a schedule.

One workflow, [`ci.yml`](../../../../.github/workflows/ci.yml), does this. Its `plan` job runs
[`cmd/ciplan`](../../cmd/ciplan/README.md) to decide what the event needs, the other jobs call
the suite workflows, and the `ci-gate` job reports the result. **`ci-gate` is the only check
branch protection requires.**

## Fast checks

They run on every pull request and on pushes to `master` and `v2`, in under five minutes with
warm caches. A pull request skips the ones whose files it does not touch.

| Check | Runs when the change touches |
|---|---|
| gitleaks (also on every push of any branch), commitlint | anything |
| actionlint, zizmor | `.github/` |
| golangci-lint in three package sets, gofumpt, `go mod tidy -diff`, `go build` and `go vet` for every tag set, `depguardcheck`, `migrationlint`, OpenAPI parity, buf lint | Go inputs: `apps/strait`, `packages/configs`, compose and env files |
| govulncheck, gosec, license check | Go inputs |
| `go test` of the changed packages and their importers (no race detector, no containers) | a package with unit tests |
| `coveragecheck` | Go inputs |
| docs lint, README check | docs, READMEs, `AGENTS.md`, `CLAUDE.md`, or Go inputs |
| Biome, manypkg, typecheck, knip, dashboard build | the TypeScript workspaces |
| `docker compose config` | compose files and their env examples |

A change under `.github/` runs all of them. Markdown alone starts no Go job.

## Labels

Add a label to run a suite on the pull request's current commit. It runs again on every push
while the label stays.

| Label | Runs |
|---|---|
| `ci:test` | the whole unit suite, plain with coverage and with the race detector |
| `ci:integration` | the integration suite in shards |
| `ci:e2e` | the Playwright suite in four shards, and the dashboard image build and smoke test |
| `ci:crash` | the crash suite at 200 kills |
| `ci:load` | the Vegeta tests, the quick validation, the `internal/e2e` load tests, and the quick P0 baseline |
| `ci:full` | all of the above, the integration suite with the race detector, every fuzz test for 30 s, the production-lease crash shard, and the `.trivyignore` expiry report |

Removing a label starts a new run without that suite.

## Runs by hand

From the Actions tab:

- `CI` runs the fast checks on any branch, with an optional suite. Its gate is named
  `ci-gate-manual`, so it never stands in for the required check.
- `Crash` runs the crash suite at 1,000 kills, strict, with the production-lease shard: the bar a
  phase exit has to meet.
- `Load Tests`, `P0 Baseline` (full tier), `Chaos`, `E2E`, `Security`, `Secret Scan`, and
  `.trivyignore expiration` run on their own.

GitHub offers a manual run only for a workflow that exists on the default branch.

## The release pull request

release-please opens it as a draft. A draft release pull request runs nothing and fails
`ci-gate`, so it cannot merge. Mark it ready for review to run the full suite. When
release-please pushes to it, the `Release Please` workflow returns it to draft. See
[releases.md](releases.md).

## How ci-gate decides

`ci-gate` runs whatever happened before it and passes only when the plan succeeded, every
planned job succeeded, and no other job failed. A planned job that was skipped or cancelled
fails it.

A label that does not start with `ci:` starts no checks, and neither does a draft change on an
ordinary pull request. Those runs report `ci-gate-ignored` and cancel nothing, so the commit
keeps its `ci-gate` result.

A new job in `ci.yml` needs a key in `cmd/ciplan` and a line in the `needs` of `ci-gate`. A test
fails otherwise.

## Shards and timings

- **Integration**: `cmd/testtimings plan` splits the packages by the times in
  `.github/test-timings.json`, 8 minutes a shard (4 with the race detector). Measure again with
  the commands in [`cmd/testtimings`](../../cmd/testtimings/README.md) when a shard runs long.
- **Crash**: `.github/crash-shards.json` names the tests of each shard and the `seconds` they took
  on 4 cores at 200 kills. A test fails when a shard passes 12 minutes; split it. The crash
  workflow fails when a test is in no shard or in two
  (`scripts/crash-shards.sh check ../../.github/crash-shards.json`).
- **Unit, lint, fuzz**: `cmd/ciplan` groups the packages and deals out the fuzz tests. A new
  package or fuzz test needs no change.

## Caches and images

The [`setup-go`](../../../../.github/actions/setup-go/action.yml) action restores the module cache
and one build cache per kind of build (`default`, `race`, `integration`, `crash`). Only pushes to
`master` and `v2` save them, so a pull request restores its base's build output and cannot
replace it.

The Postgres and Redis releases CI runs are named in one place,
[`service-images`](../../../../.github/actions/service-images/action.yml).

## Repository settings

These live on GitHub, not in the repository.

- Branch protection of `master` and `v2` requires one status check, `ci-gate`, from GitHub
  Actions.
- The labels `ci:test`, `ci:integration`, `ci:e2e`, `ci:crash`, `ci:load`, and `ci:full` exist.
- `V2_PLAN_TOKEN` is a token that can read the private plan repository, for `coveragecheck`.
  Without it, and on a pull request from a fork, the check warns and passes.
- `TURBO_TOKEN`, with the variables `TURBO_TEAM` and `TURBO_API`, turns on the Turbo remote cache.

## Check a workflow change

From the repository root:

```bash
.github/scripts/actionlint.sh   # needs actionlint 1.7.12 on PATH
zizmor .github
cd apps/strait && go test ./cmd/ciplan ./cmd/testtimings
```

Workflows and actions refer to files of this repository as `$/path`, which zizmor asks for.
actionlint does not read that form yet, so the script checks a copy that says `./`.
