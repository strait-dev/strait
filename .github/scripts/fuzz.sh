#!/usr/bin/env bash
# Fuzzes the targets of one shard, four at a time with one worker each, and
# fails when any of them does. Run from apps/strait with TARGETS set to the JSON
# list that `ciplan plan` writes ([{"package", "name", "tags"}], tags "-" for
# none) and FUZZTIME to how long each target runs. FUZZ_BUILD_ONLY=1 compiles
# the packages and fuzzes nothing: the cache job of ci.yml fills the fuzz cache
# that way.
#
# Each package is linked once, into a test binary that every target of it runs
# from: go test -fuzz would link it again for each target.
set -euo pipefail

bins="$(mktemp -d)"
trap 'rm -rf "$bins"' EXIT
export bins

# binary is where the test binary of a package built with tags is: a name that
# spells out each character a path or tag list may hold, so no two collide.
binary() {
  local name="$1 $2"
  name="${name//_/_u}"
  name="${name//\//_s}"
  name="${name//./_d}"
  name="${name//,/_c}"
  printf '%s/%s.test' "$bins" "${name// /_w}"
}
export -f binary

fuzz_one() {
  local tags="$1" package="$2" name="$3" log bin dir import
  bin="$(binary "$tags" "$package")"
  dir="${package#./}"
  import="$module"
  if [[ "$dir" != "." ]]; then
    import="$module/$dir"
  fi
  log="$(mktemp)"
  # From the package directory, as go test runs it, so that the binary finds the
  # corpus under testdata/fuzz and writes a failing input there. The cache
  # directory is the one go test would give it.
  if (cd "$package" && "$bin" -test.run '^$' -test.fuzz "^${name}\$" -test.fuzztime "${FUZZTIME:-30s}" \
    -test.parallel 1 -test.timeout 10m -test.fuzzcachedir "$cache/$import") >"$log" 2>&1; then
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
# fuzzing instrumentation.
while read -r tags package; do
  args=()
  if [[ "$tags" != "-" ]]; then
    args=(-tags "$tags")
  fi
  go test "${args[@]}" -c -fuzz '^$' -o "$(binary "$tags" "$package")" "$package" >/dev/null
done < <(cut -d' ' -f1,2 <<<"$targets" | sort -u)

if [[ -n "${FUZZ_BUILD_ONLY:-}" ]]; then
  exit 0
fi

cache="$(go env GOCACHE)/fuzz"
module="$(go list -m)"
export cache module

# xargs ends 123 when any target failed, after running the rest.
xargs -n 3 -P 4 bash -c 'fuzz_one "$@"' _ <<<"$targets"
