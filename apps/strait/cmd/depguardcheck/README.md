# cmd/depguardcheck

Command line for [`internal/depguardcheck`](../../internal/depguardcheck/README.md): it generates the
`depguard` rules in `.golangci.yml` from the module model and checks the source tree against them.

## Interface

`go run ./cmd/depguardcheck [-root apps/strait] [-write]` from `apps/strait`. Without `-write` it reports
imports that break the allowed edges; with `-write` it regenerates the rules after the model or
`internal/depguardcheck/allowlist.txt` changed.

## Invariants and gotchas

- The allowlist only shrinks: remove a line when its import goes away, then run with `-write`. A new
  edge between modules is a change to the allowed edges table in
  [architecture/overview.md](../../docs/architecture/overview.md#imports-between-packages), not a new
  allowlist line.
- Never edit the generated rules in `.golangci.yml` by hand.
