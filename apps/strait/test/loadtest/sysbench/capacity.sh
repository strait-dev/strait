#!/usr/bin/env bash
# Builds strait at four git refs, runs the capacity matrix across the builds and
# renders docs/perf/capacity.md and capacity.json.
#
#   test/loadtest/sysbench/capacity.sh [-a areas] [-c configs] [-r rounds] [-1 areas] [-o outdir] [-d docsdir] [-b] [-R] [-s]
#                                      [master=REF v2-before=REF v2-evening=REF v2-final=REF]
#
# With no refs it measures master at ac094a3c8, v2 before the P3 performance work
# at 950e5aa80, v2 at the previous matrix (f35d1942b) and the current head of
# v2-local, so the whole matrix reruns on a later head with one command:
#
#   test/loadtest/sysbench/capacity.sh
#
# -a  areas, comma separated (default all; see sysbench -list)
# -c  configurations, default,pool200 (default both)
# -r  rounds per cell, each on a fresh database and server (default 1); the report
#     gives the median with the lowest to the highest
# -1  areas measured in one round whatever -r says, comma separated
# -o  directory for builds and raw cells (default .strait/bench, gitignored)
# -d  directory the report is written to (default apps/strait/docs/perf)
# -b  use the binaries already in -o as strait-<label> instead of building the refs
# -R  resume: skip the cells already measured in -o
# -s  skip the build and the run and only render the report from the cells in -o
#
# Postgres counts statements with pg_stat_statements.track=top unless
# SYSBENCH_STATEMENT_TRACK=all is set, so a statement is a client round trip.
#
# Every cell records the health of the tables and the queue (docs/perf/queue-health.md).
# The report is written whatever they say, and then a rise past its limit on v2-final
# fails this script.
#
# SYSBENCH_TOPOLOGY, such as api=1,engine=3,gateway=1, runs every server as those
# processes of its binary instead of one.
#
# Run it from anywhere in the repository with Docker running. All areas on all
# four binaries take about an hour a round on 4 vCPU and 8 GB, so nothing else
# should run on the box while it does. Numbers from a box of another size are
# only comparable with each other.
set -euo pipefail

areas="all"
configs="default,pool200"
rounds=1
single=""
out=".strait/bench"
docs=""
render_only=0
status=0
prebuilt=0
resume=0

while getopts "a:c:r:1:o:d:bRs" opt; do
  case "$opt" in
    a) areas="$OPTARG" ;;
    c) configs="$OPTARG" ;;
    r) rounds="$OPTARG" ;;
    1) single="$OPTARG" ;;
    o) out="$OPTARG" ;;
    d) docs="$OPTARG" ;;
    b) prebuilt=1 ;;
    R) resume=1 ;;
    s) render_only=1 ;;
    *) echo "usage: $0 [-a areas] [-c configs] [-r rounds] [-1 areas] [-o outdir] [-d docsdir] [-b] [-R] [-s] [label=ref ...]" >&2; exit 2 ;;
  esac
done
shift $((OPTIND - 1))

root="$(git rev-parse --show-toplevel)"
[ -n "$docs" ] || docs="$root/apps/strait/docs/perf"

if [ "$#" -eq 0 ]; then
  set -- master=ac094a3c8 v2-before=950e5aa80 v2-evening=f35d1942b v2-final=v2-local
fi
if [ "$#" -ne 4 ]; then
  echo "need exactly four label=ref arguments: master, v2-before, v2-evening and v2-final" >&2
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
    master | v2-before | v2-evening | v2-final) ;;
    *) echo "label $label is not master, v2-before, v2-evening or v2-final" >&2; exit 2 ;;
  esac
  if [ "$label" = "$pair" ] || [ -z "$ref" ]; then
    echo "argument $pair is not label=ref" >&2
    exit 2
  fi
  if [ "$prebuilt" = 1 ] || [ "$render_only" = 1 ]; then
    # A box without the history still names the commit it was given.
    sha="$(git -C "$root" rev-parse --verify "$ref^{commit}" 2>/dev/null || echo "$ref")"
  else
    sha="$(git -C "$root" rev-parse --verify "$ref^{commit}")"
  fi
  bin_args+=(-bin "$label=$out/strait-$label")
  commit_args+=(-commit "$label=${sha:0:9}")
  if [ "$render_only" = 0 ] && [ "$prebuilt" = 0 ]; then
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
  if [ "$areas" = all ] && [ "$configs" = "default,pool200" ] && [ "$resume" = 0 ]; then rm -rf "$out/capacity"; fi
  resume_args=()
  if [ "$resume" = 1 ]; then resume_args=(-resume); fi
  export SYSBENCH_STATEMENT_TRACK="${SYSBENCH_STATEMENT_TRACK:-top}"
  "$out/sysbench" -capacity "${bin_args[@]}" -topology "${SYSBENCH_TOPOLOGY:-all=1}" -health-gate v2-final -areas "$areas" -configs "$configs" -rounds "$rounds" \
    -single-round-areas "$single" "${resume_args[@]}" -out "$out/capacity" || status=$?
  # 3 says that every result is written and a queue health limit broke.
  if [ "$status" != 0 ] && [ "$status" != 3 ]; then exit "$status"; fi
fi

mkdir -p "$docs"
"$out/sysbench" -capacity-report "$docs" "${commit_args[@]}" -out "$out/capacity" -memory-gb 8
echo "report: $docs/capacity.md and $docs/capacity.json"
exit "$status"
