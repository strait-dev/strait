# cmd/testtimings

Keeps the test timing report, [`.github/test-timings.json`](../../../../.github/test-timings.json), and
plans test shards from it.

## Interface

From `apps/strait`:

```bash
# Measure, then write the suite of the report from the go test -json output.
go test -json -p 1 -tags integration -count=1 ./... > integration.jsonl
go run ./cmd/testtimings record -suite integration -out ../../.github/test-timings.json integration.jsonl

# Print the shards of a CI matrix: at most 3, each testing 2 packages at once.
go run ./cmd/testtimings plan -suite integration -timings ../../.github/test-timings.json -shards 3 -parallel 2
```

`record -merge` updates the packages the input names and keeps the others. `plan` takes the packages to run
as arguments (`go list` output); without them it plans the packages of the report. Each shard is
`{name, packages, seconds}`: the packages go to one `go test -p`.

## Invariants and gotchas

- Measure with `-p 1` on 4 cores. Package times do not include the build, which a CI job adds.
- The report names only the tests that took at least a tenth of a second.
- The number of shards is fixed, so the number of CI jobs never follows the timings. A package is never split.
- `record` refuses a run with a failed or unfinished package: its times would plan shards that are too small.
- A test of this package fails when the checked-in integration times plan a shard over 8 minutes (4 for the
  race shards). Speed up the slow package, or give the suite another shard in `ci.yml` within the job budget.
