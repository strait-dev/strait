# report

The command that turns load test results into HTML, JSON and PDF reports, and compares two runs.
The work is in `loadtest.ReportGenerator`; see [loadtest](../../README.md).

## Interface

```bash
go run -tags=loadtest ./internal/loadtest/cmd/report -input loadtest-results/latest/ -html report.html -json report.json
```

Add `-diff <dir>` to compare with another run, and `-pdf <file>` for a PDF.

## Invariants and gotchas

It builds only with `-tags=loadtest`, and the PDF output needs Chrome or Chromium installed.

## Testing

None of its own. The generator is tested in `internal/loadtest`.
