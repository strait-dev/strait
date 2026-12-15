# cmd/ciplan

Decides what a run of [`ci.yml`](../../../../.github/workflows/ci.yml) does and whether it passed.
The flow it serves is described in [ci.md](../../docs/contributing/ci.md).

## Interface

From `apps/strait`:

```bash
# What a push runs, as the JSON the jobs of ci.yml read.
go run ./cmd/ciplan plan -event push -payload <(echo '{}')

# The packages that have integration tests, for testtimings plan.
go run ./cmd/ciplan integration-packages

# The tests that read other packages' files, and with -repository the scan of
# every tracked file: the guards and repository checks of the static job.
go run ./cmd/ciplan guards
```

- `plan` reads the event payload and, with `-changed`, the files of the pull request. It prints
  which jobs run (`run`, keyed by job name), which static checks run (`checks`), the crash and load
  settings, and the matrices of the crash, integration and fuzz jobs. `blocked` says why the gate
  must fail whatever the jobs do.
- `gate -plan -needs` is the `ci-gate` job: the plan against the results of the jobs it needs,
  as the workflow serializes them.
- `release-head` and `release-gate` read GitHub REST answers for `publish-images.yml`: the tag
  must be the merge of a release pull request whose newest `ci-gate` succeeded, and hold the same
  tree as the head that gate checked.

## Invariants and gotchas

- A plan starts at most 30 jobs, and `plan` fails otherwise. `jobs.go` says how many jobs each key
  of `run` starts; `budget_test.go` counts the same from the workflow files and compares. A new
  job, matrix leg or called workflow changes both.
- The gate fails closed. A planned job must succeed; skipped and cancelled count as failures.
- Without `-changed` every fast check runs.
- A test that reads files outside the module is listed in `readers` (`packages.go`), so that a
  change to those files runs it. Add the entry with the test.
- A unit test that reads the source or files of another package is listed in `guards.go`, and the
  static job runs it on every Go change. `guards_test.go` finds such tests from their syntax (a path
  that leaves the package, through a constant or helper too) and fails while one is not listed.
- The `specs` job runs on a full run and on a pull request that changes a model, its checker, or a file that declares a
  function or type which a table in `specs/*/README.md` names (`specs.go`). Such a name counts in its package or on its
  receiver type, and a name without either counts anywhere. Migrations are not read.
- A fuzz test behind a build tag other than `integration` makes `plan` fail rather than skip it.
- The tests in `wiring_test.go` read the workflows as text and expect job names indented by two
  spaces.
- `scripts_test.go` runs the shell the workflows depend on (`parallel.sh`, `crash-job.sh`,
  `lint-go.sh`, `release-pr.sh`).
- `crash_test.go` checks the crash shard split from the source of `internal/crash`; the static
  checks run it.
