#!/usr/bin/env bash
# Runs gosec on the module through a short path.
#
# gosec hands every file of a package to the Go package loader by its full path, and the loader
# splits a list longer than 16 KiB into two packages. internal/rest is that large, so from a long
# checkout path each half failed to compile and gosec skipped part of its analysis.
set -euo pipefail

module=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)
short=$(mktemp -d /tmp/gs.XXXX)
trap 'rm -rf "$short"' EXIT
ln -s "$module" "$short/s"
cd "$short/s"

gosec -exclude=G101,G104,G115,G117,G118,G204,G304,G404,G703,G704,G706 -exclude-dir=internal/workers/proto ./...
