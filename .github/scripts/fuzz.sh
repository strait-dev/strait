#!/usr/bin/env bash
# Fuzzes the targets of one shard, two at a time, and fails when any of them
# does. Run from apps/strait with TARGETS set to the JSON list that
# `ciplan plan` writes: [{"package", "name", "tags"}], tags "-" for none.
set -euo pipefail

fuzz_one() {
  local tags="$1" package="$2" name="$3" log args=()
  if [[ "$tags" != "-" ]]; then
    args=(-tags "$tags")
  fi
  log="$(mktemp)"
  if go test "${args[@]}" -run '^$' -fuzz "^${name}\$" -fuzztime "${FUZZTIME:-30s}" -parallel 2 \
    "$package" >"$log" 2>&1; then
    echo "ok   $package $name"
    return 0
  fi
  echo "FAIL $package $name"
  cat "$log"
  return 1
}
export -f fuzz_one

targets="$(jq -r '.[] | "\(.tags) \(.package) \(.name)"' <<<"${TARGETS:?}")"

# Compile each package for fuzzing first, one at a time: two compiles of a large
# package at once can run a runner out of memory. -fuzz '^$' builds with the
# fuzzing instrumentation and runs nothing.
while read -r tags package; do
  args=()
  if [[ "$tags" != "-" ]]; then
    args=(-tags "$tags")
  fi
  go test "${args[@]}" -run '^$' -fuzz '^$' "$package" >/dev/null
done < <(cut -d' ' -f1,2 <<<"$targets" | sort -u)

# xargs ends 123 when any target failed, after running the rest.
xargs -n 3 -P 2 bash -c 'fuzz_one "$@"' _ <<<"$targets"
