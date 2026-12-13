#!/usr/bin/env bash
# Fails when a Go dependency carries a license outside the permitted set. Strait ships as
# Apache-2.0 and self-host must stay clean, so only MIT, BSD, ISC and Apache-2.0 are allowed.
# Needs go-licenses on PATH: go install github.com/google/go-licenses/v2@v2.0.1
set -euo pipefail

module_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$module_dir"

# SPDX identifiers go-licenses reports. Keep in step with docs/contributing/dependencies.md.
allowed="MIT,BSD-2-Clause,BSD-3-Clause,ISC,Apache-2.0"

# github.com/segmentio/asm is MIT. Its subpackages carry no license file of their own, so
# go-licenses cannot identify them; the module root does.
exec go-licenses check ./... \
  --allowed_licenses="$allowed" \
  --ignore=strait \
  --ignore=github.com/segmentio/asm
