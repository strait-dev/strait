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
```

- `plan` reads the event payload and, with `-changed`, the files of the pull request. It prints
  which jobs run (`run`, keyed by job name), the crash settings, and the matrices for lint, unit,
  integration and fuzz jobs. `blocked` says why the gate must fail whatever the jobs do.
- `gate -plan -needs` is the `ci-gate` job: the plan against the results of the jobs it needs,
  as the workflow serializes them.
- `release-head` and `release-gate` read GitHub REST answers for `publish-images.yml`: the tag
  must be the merge of a release pull request whose newest `ci-gate` succeeded.

## Invariants and gotchas

- The gate fails closed. A planned job must succeed; skipped and cancelled count as failures.
- Without `-changed` every fast check runs.
- A test that reads files outside the module is listed in `readers` (`packages.go`), so that a
  change to those files runs it. Add the entry with the test.
- A fuzz test behind a build tag other than `integration` makes `plan` fail rather than skip it.
- The tests in `wiring_test.go` read the workflows as text and expect job names indented by two
  spaces.
