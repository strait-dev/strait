# cmd/coveragecheck

Command line for [`internal/coveragecheck`](../../internal/coveragecheck/README.md): it checks the coverage
matrices, which list each scenario ID and the tests that prove it, against the tests in this repository, and exits 1
when the two disagree. The matrices are in a private repository that only maintainers have.

## Interface

`go run ./cmd/coveragecheck -coverage ../../docs/coverage -src .` from `apps/strait`. It prints the first
20 problems and exits 1 on any. The checks are described in the package README.

## Invariants and gotchas

- It needs the private checkout (`docs/` at the root is a link to it), so it is not part of `go test ./...`.
- A test that names a scenario ID with no matrix row fails the check, and so does a covered row that
  cites no test that carries its ID. See [testing.md](../../docs/testing.md#scenario-ids-in-test-names).
