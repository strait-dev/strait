#!/usr/bin/env bash
# Selects crash tests the way a shard of .github/workflows/crash.yml does, and
# checks the shard split.
#
#   crash-shards.sh list <run-regexp> [skip-regexp]
#       Print the top-level tests in internal/crash that match run and not
#       skip, one per line. Fails when none match.
#
#   crash-shards.sh check <shards.json>
#       Fail unless every top-level crash test belongs to exactly one regular
#       shard of the JSON list ([{"name", "run", "skip"}]) and every shard
#       selects at least one test. A shard with "nightly": true re-runs tests of
#       the regular shards under other settings, so it only has to select one.
#
# `go test -list` ignores -skip, so skip is applied here with grep -E; the
# patterns in shards.json avoid constructs RE2 and ERE read differently.
set -euo pipefail

# The shards file path is given relative to the caller's directory; resolve it
# before changing into apps/strait.
if [[ "${1:-}" == "check" && -n "${2:-}" && "${2}" != /* ]]; then
  set -- "$1" "$PWD/$2"
fi

cd "$(dirname "${BASH_SOURCE[0]}")/.."

# list_tests prints the tests matching run and not skip, or nothing.
list_tests() {
  local run="$1" skip="${2:-}"
  local listed
  listed="$(go test -tags crash -list "$run" ./internal/crash/ | grep -E '^Test' || true)"
  if [[ -n "$skip" && -n "$listed" ]]; then
    grep -Ev -e "$skip" <<<"$listed" || true
  else
    printf '%s' "$listed"
  fi
}

cmd_list() {
  local run="${1:?usage: crash-shards.sh list <run-regexp> [skip-regexp]}"
  local skip="${2:-}"
  local tests
  tests="$(list_tests "$run" "$skip")"
  if [[ -z "$tests" ]]; then
    echo "no crash test matches run=$run skip=$skip" >&2
    return 1
  fi
  printf '%s\n' "$tests"
}

cmd_check() {
  local file="${1:?usage: crash-shards.sh check <shards.json>}"
  local all status=0 i count regular=0 name run skip nightly tests test
  declare -A claims=()

  all="$(list_tests '.')"
  if [[ -z "$all" ]]; then
    echo "no crash tests found in internal/crash" >&2
    return 1
  fi

  count="$(jq 'length' "$file")"
  for ((i = 0; i < count; i++)); do
    name="$(jq -r ".[$i].name" "$file")"
    run="$(jq -r ".[$i].run" "$file")"
    skip="$(jq -r ".[$i].skip // \"\"" "$file")"
    nightly="$(jq -r ".[$i].nightly // false" "$file")"
    tests="$(list_tests "$run" "$skip")"
    if [[ -z "$tests" ]]; then
      echo "shard $name selects no tests (run=$run skip=$skip)" >&2
      status=1
      continue
    fi
    if [[ "$nightly" == "true" ]]; then
      continue
    fi
    regular=$((regular + 1))
    while IFS= read -r test; do
      claims["$test"]=$((${claims["$test"]:-0} + 1))
    done <<<"$tests"
  done

  while IFS= read -r test; do
    case "${claims["$test"]:-0}" in
      1) ;;
      0)
        echo "$test is in no shard: add it to a shard in $file" >&2
        status=1
        ;;
      *)
        echo "$test is in ${claims["$test"]} shards: each test belongs to exactly one" >&2
        status=1
        ;;
    esac
  done <<<"$all"

  if ((status == 0)); then
    echo "ok: $(wc -l <<<"$all" | tr -d ' ') crash tests, each in exactly one of $regular regular shards"
  fi
  return "$status"
}

case "${1:-}" in
  list)
    shift
    cmd_list "$@"
    ;;
  check)
    shift
    cmd_check "$@"
    ;;
  *)
    echo "usage: crash-shards.sh list <run-regexp> [skip-regexp] | check <shards.json>" >&2
    exit 2
    ;;
esac
