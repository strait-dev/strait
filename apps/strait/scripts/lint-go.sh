#!/usr/bin/env bash
set -euo pipefail

module_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cache_root="${GOLANGCI_LINT_CACHE:-$module_dir/.cache/golangci-lint}"

if [[ "$cache_root" != /* ]]; then
  echo "GOLANGCI_LINT_CACHE must be an absolute path" >&2
  exit 2
fi

cd "$module_dir"

if [[ "$#" -eq 0 ]]; then
  set -- ./...
fi

# .golangci.yml sets how many packages are analyzed at once; a runner with more
# cores overrides it.
flags=()
if [[ -n "${STRAIT_LINT_CONCURRENCY:-}" ]]; then
  flags=(--concurrency "$STRAIT_LINT_CONCURRENCY")
fi

# The crash pass of a whole module run reads only the packages that hold a file
# constrained by the crash tag: every other file is the same in both passes, and
# linting the module twice doubles the time.
crash_patterns() {
  if [[ "$*" != ./... ]]; then
    printf '%s\n' "$@"
    return
  fi
  grep -rlE --include='*.go' '^//go:build (.*[^[:alnum:]_])?crash([^[:alnum:]_]|$)' . | xargs -n 1 dirname | sort -u
}

run_lint() {
  local name="$1"
  shift

  export GOLANGCI_LINT_CACHE="$cache_root/$name"
  mkdir -p "$GOLANGCI_LINT_CACHE"

  echo "==> golangci-lint: $name"
  golangci-lint run ${flags[@]+"${flags[@]}"} "$@"
}

run_lint_parallel() {
  local tmpdir
  tmpdir="$(mktemp -d "${TMPDIR:-/tmp}/strait-lint.XXXXXX")"

  local names=()
  local logs=()
  local pids=()
  local heartbeat_pid=""

  start_lint() {
    local name="$1"
    local log="$2"
    shift 2

    names+=("$name")
    logs+=("$log")

    (
      export GOLANGCI_LINT_CACHE="$cache_root/$name"
      mkdir -p "$GOLANGCI_LINT_CACHE"

      echo "==> golangci-lint: $name"
      golangci-lint run ${flags[@]+"${flags[@]}"} "$@"
    ) >"$log" 2>&1 &

    pids+=("$!")
  }

  start_lint default "$tmpdir/default.log" "$@"
  start_lint crash "$tmpdir/crash.log" --build-tags=crash "${crash[@]}"
  start_lint integration "$tmpdir/integration.log" "${integration[@]}" "$@"
  if [[ "${#load[@]}" -gt 0 ]]; then
    start_lint loadtest "$tmpdir/loadtest.log" --build-tags=loadtest,integration "${load[@]}"
  fi

  (
    while true; do
      sleep 30
      echo "==> golangci-lint: waiting for the default, crash, integration and load checks..."
    done
  ) &
  heartbeat_pid="$!"

  local status=0
  local i
  for i in "${!pids[@]}"; do
    if ! wait "${pids[$i]}"; then
      status=1
    fi
  done

  kill "$heartbeat_pid" 2>/dev/null || true
  wait "$heartbeat_pid" 2>/dev/null || true

  for i in "${!logs[@]}"; do
    echo "==> golangci-lint: ${names[$i]} output"
    cat "${logs[$i]}"
  done

  rm -rf "$tmpdir"
  return "$status"
}

has_build_tags=false
for arg in "$@"; do
  case "$arg" in
    --build-tags | --build-tags=*)
      has_build_tags=true
      ;;
  esac
done

if [[ "$has_build_tags" == "true" ]]; then
  run_lint custom "$@"
  exit
fi

crash=()
while IFS= read -r pattern; do
  crash+=("$pattern")
done < <(crash_patterns "$@")

# The integration tests build only with their tag, so the default pass never
# reads them. This pass holds their nolint comments to a linter and a reason;
# it reads the syntax alone, so it costs seconds and not a second lint of the
# module.
integration=(--build-tags=integration,longtest,planetscale --enable-only=nolintlint)

# The load packages hold files that build only with the loadtest and integration
# tags; a whole module run reads them under those tags too.
load=()
if [[ "$*" == ./... ]]; then
  load=(./internal/loadtest/... ./test/loadtest/...)
fi

case "${STRAIT_LINT_CONTEXT:-all}" in
  all)
    if [[ "${STRAIT_LINT_PARALLEL:-1}" == "0" ]]; then
      run_lint default "$@"
      run_lint crash --build-tags=crash "${crash[@]}"
      run_lint integration "${integration[@]}" "$@"
      if [[ "${#load[@]}" -gt 0 ]]; then
        run_lint loadtest --build-tags=loadtest,integration "${load[@]}"
      fi
    else
      run_lint_parallel "$@"
    fi
    ;;
  default)
    run_lint default "$@"
    ;;
  crash)
    run_lint crash --build-tags=crash "${crash[@]}"
    ;;
  integration)
    run_lint integration "${integration[@]}" "$@"
    ;;
  loadtest)
    run_lint loadtest --build-tags=loadtest,integration ./internal/loadtest/... ./test/loadtest/...
    ;;
  *)
    echo "STRAIT_LINT_CONTEXT must be one of: all, default, crash, integration, loadtest" >&2
    exit 2
    ;;
esac
