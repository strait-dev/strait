#!/usr/bin/env bash
# Runs actionlint on the workflows and the composite actions they use.
#
# actionlint 1.7.12 does not read the $/ self-repository form that zizmor asks
# for, so it checks a copy that says ./ instead. That also lets it check the
# inputs given to local actions and reusable workflows.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
copy="$(mktemp -d)"
trap 'rm -rf "$copy"' EXIT

cp -R "$root/.github" "$copy/"
# actionlint takes the directory holding .git as the repository root.
git init --quiet "$copy"
while IFS= read -r file; do
  sed 's#uses: \$/#uses: ./#' "$file" >"$file.local"
  mv "$file.local" "$file"
done < <(find "$copy/.github" -name '*.yml')

cd "$copy"
actionlint "$@"
