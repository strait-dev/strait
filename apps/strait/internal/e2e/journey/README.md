# journey

The end-to-end journeys: each test is one flow a customer follows, run against the real `strait` binary in `all`
mode on the stack of [internal/testutil/stack](../../testutil/stack/README.md), and driven only through the REST API,
customer endpoints the test serves, and the database for checks. A test is named by its coverage row
(`TestE2E002_...`, `TestPIPE200_...`, `TestEVT251_...`). Every file builds only with `-tags integration`.

## Interface

None. Run it from `apps/strait`:

```bash
go test -tags integration ./internal/e2e/journey/...
go test -tags integration -run 'TestE2E013' ./internal/e2e/journey/...
```

`TestMain` gives the run a container scope of its own and removes the built binary afterwards. Each journey starts
its own stack (its own database, project and process) and calls `t.Parallel`, so the package runs the journeys
side by side.

| File | Rows |
|---|---|
| `jobs_test.go` | E2E-002, 004, 005, 007, 008, 011, 013, 015, 017, 018, 019 |
| `pipelines_test.go` | E2E-021, 026, 029, PIPE-200 (the REST half) |
| `events_test.go` | E2E-032, 033, 034, EVT-251 |

## Invariants and gotchas

- A journey asserts what a customer sees: statuses, payloads, calls to its endpoints, deliveries to its sinks, and
  the answers of the API. It reads the database only to set up what has no route, such as the project row and an
  approver's role, or to move a schedule's next fire.
- The stack's client turns ids into their public form and back (`publicidtest.Transport`), so a test compares the
  UUIDs the database holds. A receiver that reads a body compares both forms.
- Time that the database keeps does not move with the stack's clock overlay: cron fires, delayed runs, TTLs and the
  webhook retry delay follow `statement_timestamp()`, and the webhook circuit breaker reads monotonic time. A
  journey keeps those waits short (a 2 s TTL, a 1 s retry delay) or waits them out: E2E-013 waits for the next
  minute's fire and E2E-034 for the breaker's minute.
- The management secret opens no debug bundle, so E2E-015 reads it with an API key of the project.
- E2E-018 waits up to the count cache's 30 s for `GET /v2/usage/meters` to show the used runs: run admission does
  not move that cache. The dashboard has no view of the limit yet (`apps/app/e2e/tests/usage/project-limits.spec.ts`
  is a fixme).

## Testing

The package is the test. A failing journey logs the last lines of its process. EVT-251 starts a ClickHouse container
of its own.
