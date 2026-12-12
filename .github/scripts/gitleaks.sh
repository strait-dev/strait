#!/usr/bin/env bash
# Scans the commits of a push or a pull request for secrets. Run from the root of
# a full clone, with PR_BASE and PR_HEAD for a pull request, or DEFAULT_BRANCH,
# HEAD_SHA, PUSH_BEFORE and REF_NAME otherwise. A run by hand on the default
# branch has no previous commit and scans the whole history.
set -euo pipefail

version=8.24.3
sha256=9991e0b2903da4c8f6122b5c3186448b927a5da4deef1fe45271c3793f4ee29c
bin="$HOME/.local/bin"

# The workflows cache this binary.
if [[ ! -x "$bin/gitleaks" ]]; then
  mkdir -p "$bin"
  tarball="$(mktemp)"
  curl -sSfL -o "$tarball" "https://github.com/gitleaks/gitleaks/releases/download/v${version}/gitleaks_${version}_linux_x64.tar.gz"
  echo "$sha256  $tarball" | sha256sum -c -
  tar xzf "$tarball" -C "$bin" gitleaks
  rm -f "$tarball"
fi

zero_sha="0000000000000000000000000000000000000000"

if [[ -n "${PR_HEAD:-}" ]]; then
  log_opts="$PR_BASE..$PR_HEAD"
elif [[ "$REF_NAME" == "$DEFAULT_BRANCH" ]]; then
  if [[ -n "$PUSH_BEFORE" && "$PUSH_BEFORE" != "$zero_sha" ]]; then
    log_opts="$PUSH_BEFORE..$HEAD_SHA"
  else
    # The merge base of this branch with itself is its head, which would leave
    # nothing to scan.
    log_opts="$HEAD_SHA"
  fi
else
  # The checkout fetches the whole history, so the default branch is here.
  merge_base="$(git merge-base HEAD "origin/$DEFAULT_BRANCH")"
  log_opts="$merge_base..HEAD"
fi

PATH="$bin:$PATH" gitleaks detect --source=. --config=apps/strait/.gitleaks.toml --no-banner --verbose --exit-code=1 --log-opts="$log_opts"
