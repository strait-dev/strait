#!/usr/bin/env bash
# Fails on a function that no binary and no test reaches, unless deadcode.allow
# names it, and on a name there that is no longer dead.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
export LC_ALL=C

# Test binaries and every tag set are roots, so a function that only a tagged
# test calls is alive.
found="$(go run golang.org/x/tools/cmd/deadcode@v0.54.0 -test -tags=integration,crash,loadtest,longtest,planetscale \
  -f='{{range .Funcs}}{{$.Path}}.{{.Name}}{{println}}{{end}}' ./...)"
found="$(sed '/^$/d' <<<"$found" | sort -u)"
allowed="$(sed -e 's/#.*//' -e 's/[[:space:]]//g' -e '/^$/d' deadcode.allow | sort -u)"

new="$(comm -23 <(echo "$found") <(echo "$allowed") | sed '/^$/d')"
stale="$(comm -13 <(echo "$found") <(echo "$allowed") | sed '/^$/d')"

status=0
if [[ -n "$new" ]]; then
  echo "Reached by no binary and no test. Delete these, or name them in deadcode.allow with a reason:"
  echo "$new"
  status=1
fi
if [[ -n "$stale" ]]; then
  echo "No longer dead, or gone. Remove these from deadcode.allow:"
  echo "$stale"
  status=1
fi
exit "$status"
