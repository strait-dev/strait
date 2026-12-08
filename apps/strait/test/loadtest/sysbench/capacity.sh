#!/usr/bin/env bash
# Builds strait at three git refs, runs the capacity matrix across the builds and
# renders docs/perf/capacity.md and capacity.json.
#
#   test/loadtest/sysbench/capacity.sh [-a areas] [-c configs] [-o outdir] [-d docsdir] [-s] [master=REF v2-before=REF v2-head=REF]
#
# With no refs it measures master at ac094a3c8, v2 before the P3 performance work
# at 950e5aa80 and the current head of v2-local, so the whole matrix reruns on a
# later head with one command:
#
#   test/loadtest/sysbench/capacity.sh
#
# -a  areas, comma separated (default all; see sysbench -list)
# -c  configurations, default,pool200 (default both)
# -o  directory for builds and raw cells (default .strait/bench, gitignored)
# -d  directory the report is written to (default apps/strait/docs/perf)
# -s  skip the build and the run and only render the report from the cells in -o
#
# Run it from anywhere in the repository with Docker running. All areas on all
# three binaries take about three hours on 4 vCPU and 8 GB, so nothing else
# should run on the box while it does. Numbers from a box of another size are
# only comparable with each other.
set -euo pipefail

areas="all"
configs="default,pool200"
out=".strait/bench"
docs=""
render_only=0

while getopts "a:c:o:d:s" opt; do
  case "$opt" in
    a) areas="$OPTARG" ;;
    c) configs="$OPTARG" ;;
    o) out="$OPTARG" ;;
    d) docs="$OPTARG" ;;
    s) render_only=1 ;;
    *) echo "usage: $0 [-a areas] [-c configs] [-o outdir] [-d docsdir] [-s] [label=ref ...]" >&2; exit 2 ;;
  esac
done
shift $((OPTIND - 1))

root="$(git rev-parse --show-toplevel)"
[ -n "$docs" ] || docs="$root/apps/strait/docs/perf"

if [ "$#" -eq 0 ]; then
  set -- master=ac094a3c8 v2-before=950e5aa80 v2-head=v2-local
fi
if [ "$#" -ne 3 ]; then
  echo "need exactly three label=ref arguments: master, v2-before and v2-head" >&2
  exit 2
fi

mkdir -p "$out/src"
out="$(cd "$out" && pwd)"

bin_args=()
commit_args=()
for pair in "$@"; do
  label="${pair%%=*}"
  ref="${pair#*=}"
  case "$label" in
    master | v2-before | v2-head) ;;
    *) echo "label $label is not master, v2-before or v2-head" >&2; exit 2 ;;
  esac
  if [ "$label" = "$pair" ] || [ -z "$ref" ]; then
    echo "argument $pair is not label=ref" >&2
    exit 2
  fi
  sha="$(git -C "$root" rev-parse --verify "$ref^{commit}")"
  bin_args+=(-bin "$label=$out/strait-$label")
  commit_args+=(-commit "$label=${sha:0:9}")
  if [ "$render_only" = 0 ]; then
    src="$out/src/$label"
    rm -rf "$src"
    mkdir -p "$src"
    git -C "$root" archive "$sha" apps/strait | tar -x -C "$src"
    echo "building $label at ${sha:0:9}"
    (cd "$src/apps/strait" && go build -o "$out/strait-$label" ./cmd/strait)
  fi
done

if [ "$render_only" = 0 ]; then
  (cd "$root/apps/strait" && go build -o "$out/sysbench" ./test/loadtest/sysbench)
  # A full run starts clean; a partial run replaces only the cells it measures.
  if [ "$areas" = all ] && [ "$configs" = "default,pool200" ]; then rm -rf "$out/capacity"; fi
  "$out/sysbench" -capacity "${bin_args[@]}" -areas "$areas" -configs "$configs" -out "$out/capacity"
fi

mkdir -p "$docs"
"$out/sysbench" -capacity-report "$docs" "${commit_args[@]}" -out "$out/capacity" -memory-gb 8
echo "report: $docs/capacity.md and $docs/capacity.json"
