# Strait Local Dogfood

The dogfood suite is a local check before a release for the Strait
dashboard and service. It runs against real local infrastructure and exercises
the product through the browser first.

## Runtime

`bun run dogfood` starts or reuses:

- Postgres 19 on `localhost:15432`
- Redis 8 on `localhost:16379`
- the Go Strait backend in `all` mode on `localhost:18082`
- the gRPC listener on `localhost:15053`
- the Vite dashboard on `localhost:5173`
- the Playwright fake customer HTTP endpoint
- a real local gRPC worker process for the worker-mode dogfood journey
- an owner/admin browser session and a limited member browser session

The default mode reuses the local database and containers so batches can be run
repeatedly without paying full setup cost each time. Use `--reset` when local
state becomes confusing.

If `DATABASE_URL` or `REDIS_URL` point at custom local ports, the harness expects
those services to already be listening. If the default ports are not listening,
the harness starts or reuses Docker containers named
`strait-app-e2e-postgres` and `strait-app-e2e-redis`.

The limited member defaults to `e2e-limited@example.com` and the same password
as `E2E_USER_PASSWORD`. Override with `E2E_LIMITED_USER_EMAIL` and
`E2E_LIMITED_USER_PASSWORD` when needed.

```bash
cd apps/app
bun run dogfood
bun run dogfood -- --list
bun run dogfood -- --doctor
bun run dogfood -- jobs
bun run dogfood -- grpc
bun run dogfood -- jobs runs pipelines
bun run dogfood -- --reset smoke
```

Use `bun run dogfood -- --doctor` when a batch cannot start. It checks the
required local tools, default Postgres and Redis ports, Docker availability,
the Strait API health endpoint, and the dashboard URL without building or
starting the full stack.

## Batches

| Batch | Purpose |
|---|---|
| `smoke` | Proves the local API, dashboard, fake endpoint, auth, project context, stats, and analytics endpoints are usable. |
| `harness` | The local stack and its setup. |
| `dashboard` | Dashboard health, metrics, activity, and core dashboard views. |
| `jobs` | Browser-first job create/edit/delete and HTTP job operation plus job list/detail coverage. |
| `grpc` | Browser-created worker-mode job dispatched through a real local gRPC worker process. |
| `runs` | Browser-first run list/detail, status visibility, retry, cancel, and run history. |
| `schedules` | Browser-first schedule create/edit/delete plus schedule list/detail operations. |
| `pipelines` | Browser-first simple pipeline create/delete plus pipeline list/detail, DAG, trigger, and pause/resume. |
| `operations` | Browser-first webhook, DLQ, event, log, search, and status-filter operations. |
| `navigation` | Sidebar navigation plus search, cursor pagination, and status-filter checks across seeded core surfaces. |
| `webhooks` | Webhook subscription operations and delivery visibility. |
| `approvals` | Approvals inbox: list, answer, late answers, phone width. |
| `dlq` | Dead-letter inspection and retry operations. |
| `events` | Events and waits of runs and pipelines. |
| `settings` | Browser-first API key create/revoke, project switching/isolation, organization, project, and settings surfaces. |
| `permissions` | Owner versus limited-member behavior, direct denied actions, and project isolation. |
| `visual` | Responsive layout, charts, keyboard accessibility, and theme checks. |
| `all` | Every batch except `harness` and `visual`. |

## Exclusions

The suite leaves out email magic links, SSO, passkeys, marketing/contact forms, and third-party
provider callback wiring. Those need separate staged or provider-contract
checks.

## Completion Standard

The dogfood run passes only when browser actions and backend state agree. API
helpers may seed prerequisites and assert final state, but they should not
replace the user action being tested.
