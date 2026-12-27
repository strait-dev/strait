#!/usr/bin/env bash
# Model-checks every TLA+ spec under specs/. A configuration whose name contains "Broken" or
# "Finding" must report a violation; every other configuration must pass. A finding that stops
# failing means the code or the model changed, and its README needs another look.
# A first line "\* Breaks: Promise" in a configuration names the promise it must break, so breaking
# another one is a failure.
# Arguments name the directories to check: scripts/check-specs.sh runs claim. Without one, all.
# --shard 1/2 checks every second directory from the first, so 1/2 and 2/2 together check all.
# Needs everystate on PATH: npm install -g everystate@0.4.11
set -euo pipefail

module_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$module_dir/specs"

shard=1
shards=1
if [[ ${1:-} == --shard ]]; then
  if [[ ! ${2:-} =~ ^([1-9][0-9]*)/([1-9][0-9]*)$ ]] || ((BASH_REMATCH[1] > BASH_REMATCH[2])); then
    echo "check-specs: --shard takes a number and a count, such as 1/2" >&2
    exit 1
  fi
  shard="${BASH_REMATCH[1]}"
  shards="${BASH_REMATCH[2]}"
  shift 2
fi

everystate="${EVERYSTATE:-everystate}"
if ! command -v "$everystate" >/dev/null 2>&1; then
  echo "check-specs: $everystate not found" >&2
  exit 1
fi

output="$(mktemp)"
trap 'rm -f "$output"' EXIT

failures=0
checked=0

report_failure() {
  echo "FAIL  $1: $2" >&2
  tail -n 40 "$output" >&2
  failures=$((failures + 1))
}

check() {
  local spec="$1" config="$2" status=0 promise
  "$everystate" -workers auto -config "$config" "$spec" >"$output" 2>&1 || status=$?
  checked=$((checked + 1))

  case "$(basename "$config")" in
    *Broken* | *Finding*)
      # 11 deadlock, 12 invariant, 13 temporal property. A broken type invariant is a broken
      # model, not the violation the configuration is there to show.
      if [[ $status != 11 && $status != 12 && $status != 13 ]]; then
        report_failure "$config" "expected a violation, got exit $status"
        return
      fi
      if grep -q "Invariant TypeOK is violated" "$output"; then
        report_failure "$config" "violates TypeOK"
        return
      fi
      promise="$(sed -n 's/^\\\* Breaks: *\([A-Za-z]*\).*/\1/p' "$config")"
      if [[ -n $promise ]] && ! grep -Eq "(Invariant|property) $promise (is|was) violated" "$output"; then
        report_failure "$config" "does not break $promise"
        return
      fi
      echo "ok    $config (violation, as expected)"
      ;;
    *)
      if [[ $status != 0 ]]; then
        report_failure "$config" "expected no violation, got exit $status"
        return
      fi
      echo "ok    $config"
      ;;
  esac
}

if [[ $# == 0 ]]; then
  set -- */
fi
position=0
for dir in "$@"; do
  dir="${dir%/}"
  # common/ holds modules that specs EXTEND through a symlink in their own directory.
  if [[ $dir == common ]]; then
    continue
  fi
  position=$((position + 1))
  if (((position - shard) % shards != 0)); then
    continue
  fi
  specs=()
  for candidate in "$dir"/*.tla; do
    if [[ ! -L $candidate ]]; then
      specs+=("$candidate")
    fi
  done
  if [[ ${#specs[@]} != 1 || ! -f ${specs[0]} ]]; then
    echo "FAIL  $dir: expected exactly one .tla file" >&2
    failures=$((failures + 1))
    continue
  fi
  spec="${specs[0]}"
  for link in "$dir"/*.tla; do
    if [[ -L $link && ! -f $link ]]; then
      echo "FAIL  $link is a dangling link" >&2
      failures=$((failures + 1))
    fi
  done
  name="$(basename "$spec" .tla)"
  for required in "$dir/$name.cfg" "$dir/${name}Broken.cfg"; do
    if [[ ! -f $required ]]; then
      echo "FAIL  $required is missing" >&2
      failures=$((failures + 1))
    fi
  done
  for config in "$dir"/*.cfg; do
    check "$spec" "$config"
  done
done

if [[ $checked == 0 ]]; then
  echo "check-specs: no configuration found" >&2
  exit 1
fi
if [[ $failures != 0 ]]; then
  echo "check-specs: $failures failure(s) in $checked configuration(s)" >&2
  exit 1
fi
echo "check-specs: $checked configuration(s) behaved as expected"
