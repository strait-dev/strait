#!/usr/bin/env bash
# Runs the source checks that no test of the changed package reaches: the guards that read other
# packages, the import rules, the lint rule tests, the crash shard split, formatting and dead code.
# CI runs each of them under the same name (.github/workflows/static.yml, and lint.yml for deadcode).
# NilAway stays in CI: it needs more memory than a small machine has.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

status=0
../../.github/scripts/parallel.sh \
  "guards=go run ./cmd/ciplan guards" \
  "imports=go run ./cmd/depguardcheck" \
  "lint-rules=go test -count=1 -timeout=10m ./internal/depguardcheck/ ./internal/httputil/" \
  "crash-shards=go test -count=1 -run 'TestEveryCrashTestIsInOneShard|TestCrashTestsLiveWhereCIRunsThem' ./cmd/ciplan/" \
  "gofumpt=unformatted=\"\$(go run mvdan.cc/gofumpt@v0.12.0 -l .)\"
    if [[ -n \"\$unformatted\" ]]; then
      echo \"gofumpt would change these files:\"
      echo \"\$unformatted\"
      exit 1
    fi" || status=1

# On its own: it loads the whole module, and beside the others it runs out of memory at 8 GB.
echo "deadcode"
./scripts/deadcode.sh || status=1

exit "$status"
