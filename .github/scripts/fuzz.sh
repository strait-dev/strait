#!/usr/bin/env bash
# Fuzzes the targets of one shard, four at a time with one worker each, and
# fails when any of them does. Run from apps/strait with TARGETS set to the JSON
# list that `ciplan plan` writes ([{"package", "name", "tags"}], tags "-" for
# none) and FUZZTIME to how long each target runs. FUZZ_BUILD_ONLY=1 compiles
# the packages and fuzzes nothing: the cache job of ci.yml fills the fuzz cache
# that way.
set -euo pipefail

fuzz_one() {
  local tags="$1" package="$2" name="$3" log args=()
  if [[ "$tags" != "-" ]]; then
    args=(-tags "$tags")
  fi
  log="$(mktemp)"
  if go test "${args[@]}" -run '^$' -fuzz "^${name}\$" -fuzztime "${FUZZTIME:-30s}" -parallel 1 \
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

if [[ -n "${FUZZ_BUILD_ONLY:-}" ]]; then
  exit 0
fi

# xargs ends 123 when any target failed, after running the rest.
xargs -n 3 -P 4 bash -c 'fuzz_one "$@"' _ <<<"$targets"
