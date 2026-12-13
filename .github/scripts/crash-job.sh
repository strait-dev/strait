#!/usr/bin/env bash
# Runs the crash shards of one job of .github/workflows/crash.yml, LANES at a
# time, each as its own go test with its own containers. Run from apps/strait.
#
#   JOB            job number of the shards in .github/crash-shards.json
#   LANES          shards that run at once
#   NIGHTLY        "true" adds the shards marked nightly
#   KILLS          kills per kill-loop test, unless a shard sets its own
#   STRICT         "true" runs the known failures instead of skipping them
#   GO_TEST_TIMEOUT  timeout of one shard, unless it sets its own
#
# Each shard writes crash-<name>.log; its output is printed when it ends.
set -euo pipefail

shards="${SHARDS_FILE:-../../.github/crash-shards.json}"
: "${JOB:?}" "${LANES:?}" "${KILLS:?}" "${GO_TEST_TIMEOUT:?}"

# The longest shard first, so that the short ones fill the other lane.
selected="$(jq -c --argjson job "$JOB" --argjson nightly "${NIGHTLY:-false}" \
  '[.[] | select(.job == $job and ((.nightly // false | not) or $nightly))]
   | sort_by(-.seconds) | .[]' "$shards")"
if [[ -z "$selected" ]]; then
  echo "no crash shard has job $JOB" >&2
  exit 1
fi

# Build once, so that the lanes do not compile the same packages at once.
go test -c -tags crash -o /dev/null ./internal/crash/

run_shard() {
  local shard="$1" name run skip lease kills timeout status=0
  name="$(jq -r .name <<<"$shard")"
  run="$(jq -r .run <<<"$shard")"
  skip="$(jq -r '.skip // "^$"' <<<"$shard")"
  lease="$(jq -r '.lease // ""' <<<"$shard")"
  kills="$(jq -r --arg d "$KILLS" '.kills // $d' <<<"$shard")"
  timeout="$(jq -r --arg d "$GO_TEST_TIMEOUT" '.go_test_timeout // $d' <<<"$shard")"

  local env=(STRAIT_CRASH_KILLS="$kills" STRAIT_CRASH_STRICT="$([[ "${STRICT:-false}" == true ]] && echo 1 || echo 0)")
  if [[ -n "$lease" ]]; then
    env+=(STRAIT_CRASH_LEASE="$lease")
  fi
  echo "shard=$name ${env[*]}" >"crash-$name.log"
  env "${env[@]}" go test -tags crash -count=1 -v -timeout="$timeout" \
    -run "$run" -skip "$skip" ./internal/crash/... >>"crash-$name.log" 2>&1 || status=$?

  # One write at a time, or the logs of two lanes interleave.
  (
    flock 9
    echo "::group::$name: exit $status"
    cat "crash-$name.log"
    echo "::endgroup::"
  ) 9>crash-output.lock
  return "$status"
}
export -f run_shard
export KILLS GO_TEST_TIMEOUT STRICT

# xargs ends 123 when any shard failed, after running the rest.
tr '\n' '\0' <<<"$selected" | xargs -0 -n 1 -P "$LANES" bash -c 'set -euo pipefail; run_shard "$1"' _
