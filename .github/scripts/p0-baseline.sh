#!/usr/bin/env bash
# Runs the P0 latency and throughput baseline. Run from apps/strait with
# LOADTEST_TIER set to quick or full; results go to p0-results.
set -euo pipefail

export LOADTEST_RESULTS_DIR="$PWD/p0-results"
export STRAIT_TEST_FRESH_CONTAINER=1
nproc
go test -tags "loadtest,integration" -count=1 -v \
  -run '^TestP0' -timeout 90m \
  ./test/loadtest/ 2>&1 | tee p0-baseline.log
