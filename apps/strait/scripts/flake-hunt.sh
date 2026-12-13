#!/usr/bin/env bash
# Reruns Go packages N times and prints how often each test failed, so that a flake is a number
# and a fix can be shown to remove it.
#
#   scripts/flake-hunt.sh [-n runs] [-p parallel] [-t tags] [-r regexp] [-c count] [-T timeout] packages...
#
#   -n  how many times to run `go test` (default 5). Each run is a new test process, so it
#       starts its own containers: it catches failures of the container lifecycle too.
#   -p  `go test -p`, how many packages run at once (default 2, what CI uses).
#   -t  build tags (default integration). Use "crash" for internal/crash.
#   -r  `go test -run` filter.
#   -c  `go test -count` inside each run (default 1): reruns tests in one process, which
#       catches state a test leaves behind.
#   -T  `go test -timeout` (default 20m).
#
# Output: one line per failing test with the number of runs it failed in, then the log of
# each failing run, kept under $FLAKE_HUNT_DIR (default .cache/flake-hunt). A run that fails
# without naming a test (a panic, a timeout, a package that did not start) is counted as
# "<package> (package)". The exit status is 1 when any run failed.
set -uo pipefail

module_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$module_dir"

runs=5 parallel=2 tags=integration filter="" count=1 timeout=20m
while getopts "n:p:t:r:c:T:h" opt; do
  case "$opt" in
    n) runs="$OPTARG" ;;
    p) parallel="$OPTARG" ;;
    t) tags="$OPTARG" ;;
    r) filter="$OPTARG" ;;
    c) count="$OPTARG" ;;
    T) timeout="$OPTARG" ;;
    *) sed -n '2,21p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 2 ;;
  esac
done
shift $((OPTIND - 1))
if [[ $# -eq 0 ]]; then
  echo "flake-hunt: name at least one package, for example ./internal/store/" >&2
  exit 2
fi

out="${FLAKE_HUNT_DIR:-$module_dir/.cache/flake-hunt}/$(date +%Y%m%d-%H%M%S)"
mkdir -p "$out"
: >"$out/failures.txt"

args=(-tags "$tags" -count "$count" -p "$parallel" -timeout "$timeout")
[[ -n "$filter" ]] && args+=(-run "$filter")

failed_runs=0
for ((i = 1; i <= runs; i++)); do
  log="$out/run-$i.log"
  echo "flake-hunt: run $i of $runs" >&2
  if go test "${args[@]}" "$@" >"$log" 2>&1; then
    rm -f "$log"
    continue
  fi
  failed_runs=$((failed_runs + 1))
  {
    # A failed test names itself, once per level of subtest, so keep the leaf names too.
    grep -E '^[[:space:]]*--- FAIL: ' "$log" | sed -E 's/^[[:space:]]*--- FAIL: ([^ ]+).*/\1/'
    # A package that failed without a test: build error, panic, timeout, TestMain.
    awk '/^FAIL\t/ {print $2 " (package)"}' "$log"
  } | sort -u >>"$out/failures.txt"
done

echo
echo "flake-hunt: $failed_runs of $runs runs failed (tags=$tags -p $parallel -count $count)"
if [[ -s "$out/failures.txt" ]]; then
  sort "$out/failures.txt" | uniq -c | sort -rn | awk '{c=$1; $1=""; printf "%4d of %d  %s\n", c, '"$runs"', substr($0,2)}'
  echo "logs: $out"
  exit 1
fi
rmdir "$out" 2>/dev/null || true
