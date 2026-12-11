# cmd/testtimings

Keeps the test timing report, [`.github/test-timings.json`](../../../../.github/test-timings.json), and
plans test shards from it.

## Interface

From `apps/strait`:

```bash
# Measure, then write the suite of the report from the go test -json output.
go test -json -p 1 -tags integration -count=1 ./... > integration.jsonl
go run ./cmd/testtimings record -suite integration -out ../../.github/test-timings.json integration.jsonl

# Print the shards of a CI matrix, none longer than the target.
go run ./cmd/testtimings plan -suite integration -timings ../../.github/test-timings.json -target 8m
```

`record -merge` updates the packages the input names and keeps the others. `plan` takes the packages to run
as arguments (`go list` output); without them it plans the packages of the report. Each shard is
`{name, packages, run, skip, seconds}`, and `run` and `skip` go to `go test -run` and `-skip`.

## Invariants and gotchas

- Measure with `-p 1` on 4 cores. Package times do not include the build, which a CI job adds.
- The report names only the tests that took at least a tenth of a second.
- A package longer than the target is split by top-level test. The first part skips what the others run, so a
  test added after the report still runs. Every part of a split package starts its own containers.
- `record` refuses a run with a failed or unfinished package: its times would plan shards that are too small.
- A test of this package fails when the checked-in integration times plan a shard over 8 minutes. Split the
  slow test, or measure again.
