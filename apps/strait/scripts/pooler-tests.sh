#!/usr/bin/env bash
# Runs the API integration tests whose server connects as the application role
# through a transaction-mode PgBouncer: once with prepared statements, which the
# pooler tracks, and once without. Pass "prepared" or "unprepared" for one of them.
# Needs Docker.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../internal/rest"
[[ $# -gt 0 ]] || set -- prepared unprepared

# TestAwaitedSpawnRowsRead is in one of the files, but opens a pool of its own.
tests=$(grep -l 'appRoleScopedPool(' ./*_integration_test.go |
	xargs sed -nE 's/^func (Test[A-Za-z0-9_]+)\(t \*testing\.T\).*/\1/p' |
	grep -vx TestAwaitedSpawnRowsRead | sort -u | paste -sd'|' -)

binary=$(mktemp)
trap 'rm -f "$binary"' EXIT
go test -tags=integration -c -o "$binary" .
for protocol in "$@"; do
	echo "== through PgBouncer, $protocol"
	STRAIT_TEST_POOLER=$protocol "$binary" -test.run "^($tests)\$" -test.timeout 10m
done
