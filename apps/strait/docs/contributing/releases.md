# Releases

[release-please](https://github.com/googleapis/release-please) cuts every release from the
Conventional Commit history on `master`. Nobody tags, runs goreleaser, or edits the changelog
by hand.

## How a release happens

1. Conventional commits land on `master`. The `Release Please` workflow runs on every push and
   keeps one open release pull request, as a draft, up to date with the next version, the
   rendered `CHANGELOG.md`, and an updated `.release-please-manifest.json`.
2. Mark the pull request ready for review. [CI](ci.md) runs the full suite on it: the fast
   checks, unit (under the race detector), integration (under the race detector), E2E, the crash suite at 200 kills (some shards set their own count) with known
   failures strict, load, and fuzzing. A draft fails `ci-gate`, so it cannot merge.
3. Merging it creates the `vX.Y.Z` tag and a GitHub Release.
4. The tag push triggers `Publish Docker Images`. It first checks that the tagged commit is the
   merge of a release pull request whose `ci-gate` passed and holds the same files as the head that
   gate checked. For the API image and the strait-app image it then builds without a cache, pushes
   to GHCR by digest, scans (Trivy), signs (cosign keyless), and only then tags the image with the
   version and `latest`. The API image also gets `v<major>`, such as `v2`, which `strait dev` of the CLI pulls. An image that fails the scan is never tagged.

Every push to `master` returns the open release pull request to draft and merges `master` into its
branch ([`release-pr.sh`](../../../../.github/scripts/release-pr.sh)), whether or not
release-please pushed to it: a `refactor:`, `build:` or `chore:` commit changes what would ship
without changing the release notes. Mark it ready again to run the suite on the new head.

A release pull request that is behind `master` fails `ci-gate`. One merged between a push to
`master` and that update tags commits the suite did not run, and `Publish Docker Images` refuses the
tag. Do not move it. Cut the next release instead:

1. If a `feat:`, `fix:`, `perf:` or `revert:` commit has landed on `master` since the tag,
   release-please already has the next release pull request open.
2. If none has, land an empty commit that names the next version:
   `git commit --allow-empty -m "chore: release X.Y.Z" -m "Release-As: X.Y.Z"`. A squash merge
   keeps the version only if the `Release-As:` line stays in the commit body.
3. Mark that pull request ready, and merge it when `ci-gate` passes.

`draft-pull-request` in `release-please-config.json` drafts the pull request. Its `draft` option
is another thing, which drafts the GitHub Release and creates no tag; it stays `false`. The package
has no `package-name` and no `component`: with either one, release-please creates no tag after the merge.

When the merged release pull request still has the label `autorelease: pending`, it got no tag. Fix the
cause, then run the `Release Please` workflow by hand on `master`: it tags the merge commit of that pull
request. GitHub starts no workflow for a tag whose commit message has `[skip ci]`; start
`Publish Docker Images` by hand from the tag then.

Running `Publish Docker Images` by hand runs the same CI check, and it builds images only when
started from a `v*` tag.

The version source of truth is `.release-please-manifest.json`. release-please writes it;
leave it to release-please.

## Release checklist

Check these on the release pull request before merging it.

- **The expired `.trivyignore` entries are dealt with.** The `.trivyignore` expiry step of
  `static checks` lists them in its summary. Remove each one or review it and move its date.
- **The self-host stack builds from the checkout.** `docker-compose.selfhost.yml` pins no release:
  it builds `apps/strait` and `apps/app`. Before merging, start it from the release commit on an empty
  database (`make selfhost`), check `/health/ready`, and run one job to completion.

## Bump rules

release-please reads the commit types and `release-please-config.json`:

| Commit | Bump |
|---|---|
| `feat:` | minor, also before 1.0 (`bump-patch-for-minor-pre-major` is false) |
| `fix:`, `perf:` | patch |
| `revert:` | patch, listed in the changelog |
| `feat!:` or a `BREAKING CHANGE:` footer | major after 1.0, minor before 1.0 (`bump-minor-pre-major` is true) |
| `docs:`, `test:`, `refactor:`, `build:`, `ci:`, `chore:`, `style:` | none, hidden from the changelog |

## Tag protection

`v*` tags are protected by a repository ruleset (Settings, Rules, Rulesets, `Protect v* tags`):

- Creating, updating, and deleting any `refs/tags/v*` is restricted.
- Bypass: the `strait-release-please` GitHub App, which pushes the release tag, and repo
  admins.

The ruleset exists because local tag pushes once went out by accident. To push or delete a
`v*` tag by hand, act as a repo admin or disable the ruleset for that one change, then turn it
back on.

To recreate the ruleset if it is deleted (replace the App ID if the App is regenerated):

```bash
gh api repos/strait-dev/strait/rulesets --method POST --input - <<'JSON'
{
  "name": "Protect v* tags",
  "target": "tag",
  "enforcement": "active",
  "conditions": { "ref_name": { "include": ["refs/tags/v*"], "exclude": [] } },
  "rules": [
    { "type": "creation" },
    { "type": "update" },
    { "type": "deletion" }
  ],
  "bypass_actors": [
    { "actor_id": 3666235, "actor_type": "Integration", "bypass_mode": "always" },
    { "actor_id": 5,       "actor_type": "RepositoryRole", "bypass_mode": "always" }
  ]
}
JSON
```

Done when `gh api repos/strait-dev/strait/rulesets` lists `Protect v* tags` as active.
