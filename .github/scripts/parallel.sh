#!/usr/bin/env bash
# Runs named commands at once and fails when any of them does.
#
#   parallel.sh name=command [name=command...]
#
# Each command runs in its own bash with -euo pipefail. Its output is held back
# until it ends and printed as one group, so that the logs do not interleave.
set -euo pipefail

if (($# == 0)); then
  echo "parallel.sh: no command to run" >&2
  exit 2
fi
for spec in "$@"; do
  if [[ "$spec" != ?*=?* ]]; then
    echo "parallel.sh: want name=command, got $spec" >&2
    exit 2
  fi
done

logs="$(mktemp -d)"
trap 'rm -rf "$logs"' EXIT

pids=()
i=0
for spec in "$@"; do
  (
    start=$SECONDS
    status=0
    bash -euo pipefail -c "${spec#*=}" >"$logs/$i.log" 2>&1 || status=$?
    echo $((SECONDS - start)) >"$logs/$i.seconds"
    exit "$status"
  ) &
  pids+=("$!")
  i=$((i + 1))
done

failed=()
i=0
for spec in "$@"; do
  name="${spec%%=*}"
  result=ok
  if ! wait "${pids[$i]}"; then
    result=FAILED
    failed+=("$name")
  fi
  echo "::group::$name: $result after $(cat "$logs/$i.seconds" 2>/dev/null || echo '?')s"
  cat "$logs/$i.log"
  echo "::endgroup::"
  i=$((i + 1))
done

if ((${#failed[@]} > 0)); then
  echo "::error::failed: ${failed[*]}"
  exit 1
fi
