# Dependencies

Every Go and JavaScript dependency tracks its latest stable release through Renovate, and every
Go dependency must carry a permissive license. This page says how both are enforced.

## Rules

- A Go dependency must be licensed MIT, BSD (2 or 3 clause), ISC or Apache-2.0. GPL, AGPL, SSPL,
  BSL, MPL and any license go-licenses cannot identify are refused. Strait ships as Apache-2.0
  and self-host must stay clean.
- Prefer the standard library and the packages already in `go.mod`. A pull request that adds a
  package says what it replaces and why our own code is worse.
- A package before 1.0 is pinned, and each upgrade of it is reviewed in its own pull request.
- A major upgrade runs the full load and crash suites before it merges.
- Nothing new may hold state outside Postgres.

## The license check

CI runs `apps/strait/scripts/check-licenses.sh` in the `license-check` job of
`.github/workflows/security.yml`. Run it yourself after adding a package:

```bash
go install github.com/google/go-licenses/v2@v2.0.1
cd apps/strait && ./scripts/check-licenses.sh
```

The script checks the packages reachable from `./...` against the allowed list in the script. It
skips only the module itself and `github.com/segmentio/asm`, which is MIT but has no license
file in its subpackages. To allow another module, name it in the script with the reason.

## Renovate

`renovate.json` at the repository root configures Renovate for every manager it finds: Go
modules, the Bun workspaces, GitHub Actions, Dockerfiles and Compose files.

- Unstable releases are ignored, so each update is a stable release.
- A package whose current version is below 1.0 is pinned, never automerged, and labeled
  `pre-1.0`.
- A major update is labeled `needs-load-and-crash`: run `go test -tags crash ./internal/crash/...`
  and the load suite before merging it.
- Go minor and patch updates of packages at 1.0 or later arrive in one pull request a week.
- GitHub Actions stay pinned to a commit digest, which `zizmor` requires.

The `Renovate config` workflow validates the file with `renovate-config-validator --strict`
whenever `renovate.json` changes. Validate it locally:

```bash
npx --yes --package renovate@45.16.2 -- renovate-config-validator --strict
```

`TestDependencyPolicy` in `internal/docscheck` fails when the allowed licenses in the script drift
from the rule, when the CI job stops calling the script, or when the pre-1.0 and major rules leave
`renovate.json`.
