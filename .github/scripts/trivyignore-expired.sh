#!/usr/bin/env bash
# Lists the entries of a .trivyignore that have no exp:YYYY-MM-DD marker or whose
# date has passed, as a Markdown list on stdout, and exits 1 when there is one.
#
#   trivyignore-expired.sh <file> [today as YYYY-MM-DD]
set -euo pipefail

file="${1:?usage: trivyignore-expired.sh <file> [today]}"
today="${2:-$(date -u +%Y-%m-%d)}"
status=0

while IFS= read -r line || [[ -n "$line" ]]; do
  [[ -z "${line// /}" || "${line:0:1}" == "#" ]] && continue
  cve="$(awk '{print $1}' <<<"$line")"
  exp="$(grep -oE 'exp:[0-9]{4}-[0-9]{2}-[0-9]{2}' <<<"$line" | head -n1 | cut -d: -f2 || true)"
  if [[ -z "$exp" ]]; then
    echo "- \`$cve\` has no \`exp:YYYY-MM-DD\` marker"
    status=1
  elif [[ "$exp" < "$today" ]]; then
    echo "- \`$cve\` expired on \`$exp\`"
    status=1
  fi
done <"$file"

exit "$status"
