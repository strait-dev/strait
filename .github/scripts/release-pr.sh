#!/usr/bin/env bash
# Run by release-please.yml after every push to the release branch. The open
# release pull request goes back to draft and takes the new commits, whether or
# not release-please pushed to it: a refactor, build or chore commit changes what
# would ship but not the release notes. The full suite of ci.yml runs again when
# someone marks it ready.
#
#   REPO      owner/name
#   BASE      branch the release is cut from
#   GH_TOKEN  token of the release-please App, so that the update starts ci.yml
set -euo pipefail
: "${REPO:?}" "${BASE:?}"

pulls="$(gh pr list --repo "$REPO" --base "$BASE" --state open --limit 1000 \
  --json number,headRefName,isCrossRepository,isDraft)"
release="$(jq -r '.[]
  | select((.isCrossRepository | not) and (.headRefName | startswith("release-please--")))
  | "\(.number) \(.isDraft)"' <<<"$pulls")"

while read -r number draft; do
  [[ -n "$number" ]] || continue
  # Draft first: the update starts a run of ci.yml, which on a ready pull request
  # is the full suite.
  if [[ "$draft" == false ]]; then
    gh pr ready "$number" --repo "$REPO" --undo </dev/null
  fi
  gh pr update-branch "$number" --repo "$REPO" </dev/null
done <<<"$release"
