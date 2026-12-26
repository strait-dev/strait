#!/usr/bin/env bash
# Builds strait at each git ref and runs the system benchmark across the builds.
#
#   test/loadtest/sysbench/compare.sh [-s scenarios] [-r rounds] [-o outdir] label=ref ...
#
# The label master is the baseline the report compares against. Run it from anywhere
# in the repository with Docker running; it needs about 40 minutes per round for all
# scenarios on 4 vCPU. Build output and results go under the output directory
# (default .strait/bench), which is gitignored.
#
# Example, the pool 200 comparison of the baseline, the previous v2 and a candidate:
#
#   test/loadtest/sysbench/compare.sh -r 2 master=master v2-old=950e5aa80 v2-new=v2-local
set -euo pipefail

scenarios="a-http-fast-300-pool200,b-tenants-300-pool200,b-tenants-pool200"
rounds=2
out=".strait/bench"

while getopts "s:r:o:" opt; do
  case "$opt" in
    s) scenarios="$OPTARG" ;;
    r) rounds="$OPTARG" ;;
    o) out="$OPTARG" ;;
    *) echo "usage: $0 [-s scenarios] [-r rounds] [-o outdir] label=ref ..." >&2; exit 2 ;;
  esac
done
shift $((OPTIND - 1))

if [ "$#" -lt 2 ]; then
  echo "need at least two label=ref arguments" >&2
  exit 2
fi

root="$(git rev-parse --show-toplevel)"
mkdir -p "$out/src" "$out/results"
out="$(cd "$out" && pwd)"

bin_args=()
for pair in "$@"; do
  label="${pair%%=*}"
  ref="${pair#*=}"
  if [ "$label" = "$pair" ] || [ -z "$label" ] || [ -z "$ref" ]; then
    echo "argument $pair is not label=ref" >&2
    exit 2
  fi
  sha="$(git -C "$root" rev-parse --verify "$ref^{commit}")"
  src="$out/src/$label"
  rm -rf "$src"
  mkdir -p "$src"
  git -C "$root" archive "$sha" apps/strait | tar -x -C "$src"
  echo "building $label at ${sha:0:9}"
  (cd "$src/apps/strait" && go build -o "$out/strait-$label" ./cmd/strait)
  bin_args+=(-bin "$label=$out/strait-$label")
done

(cd "$root/apps/strait" && go build -o "$out/sysbench" ./test/loadtest/sysbench)

"$out/sysbench" "${bin_args[@]}" -scenarios "$scenarios" -rounds "$rounds" -out "$out/results"
"$out/sysbench" -report -out "$out/results" > "$out/report.md"
echo "report: $out/report.md"
