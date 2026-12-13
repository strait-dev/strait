# Dependencies

Every Go and JavaScript dependency tracks its latest stable release, and every Go dependency
must carry a permissive license. Upgrades are made by hand: no bot opens them.

## Rules

- A Go dependency must be licensed MIT, BSD (2 or 3 clause), ISC or Apache-2.0. GPL, AGPL, SSPL,
  BSL, MPL and any license go-licenses cannot identify are refused. Strait ships as Apache-2.0
  and self-host must stay clean.
- Prefer the standard library and the packages already in `go.mod`. A pull request that adds a
  package says what it replaces and why our own code is worse.
- A package before 1.0 is pinned, and each upgrade of it is reviewed in its own pull request.
- A major upgrade runs the load and crash suites before it merges: put the `ci:load` and
  `ci:crash` labels on its pull request ([ci.md](ci.md)).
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

## Staying current

Go, every module in `go.mod` and every service image are upgraded by hand at the start of each
phase of work.

```bash
cd apps/strait && make freshness
```

`make freshness` asks the module proxy whether `go.mod` names the latest stable Go and whether any
requirement has a newer release, including the next major of a direct one. A module held back on
purpose is listed with its reason in `heldBackModules` in `internal/docscheck`. The check needs the
network, so `go test ./...` skips it; in CI, run the `Security` workflow by hand and read its
`freshness` job.

The rest is offline and runs with every `go test ./...`:

- Every place that names a Go release (Dockerfiles, the runtime image, tool cache keys, the setup
  instructions) follows the `go` line of `go.mod`. `go mod tidy` removes a `toolchain` line that
  repeats it, so there is none.
- Each service image has one exact tag, listed in `serviceImages` in `internal/docscheck`, and the
  compose files, workflows, scripts and `testutil` name that tag. To upgrade a service, change the
  list and then every place the test names.

`TestDependencyPolicy` in `internal/docscheck` fails when the allowed licenses in the script drift
from the rule or when the CI job stops calling the script.
