# Releases

[release-please](https://github.com/googleapis/release-please) cuts every release from the
Conventional Commit history on `master`. Nobody tags, runs goreleaser, or edits the changelog
by hand.

## How a release happens

1. Conventional commits land on `master`. The `Release Please` workflow runs on every push and
   keeps one open release pull request up to date with the next version, the rendered
   `CHANGELOG.md`, and an updated `.release-please-manifest.json`.
2. Merging that pull request creates the `vX.Y.Z` tag and a GitHub Release.
3. The tag push triggers `Publish Docker Images`, which builds, scans (Trivy), signs (cosign
   keyless), and publishes the API image and the strait-app image to GHCR.

The version source of truth is `.release-please-manifest.json`. release-please writes it;
leave it to release-please.

## Release checklist

Check these on the release pull request before merging it.

- **The self-host stack needs v2 images.** `docker-compose.selfhost.yml` runs only with a v2 server
  image and a v2 dashboard image: its `strait-roles` service calls `strait_grant_app_role` and
  `strait_setup_dashboard_role`, which the `0.1.x` images' migrations do not create, so the stack
  stops there. The pins stay where they are until a v2 release exists. Confirm that the release pull
  request moves all four `x-release-please-version` lines to it, and that both images are published
  under that tag before pointing anyone at the Compose file.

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
