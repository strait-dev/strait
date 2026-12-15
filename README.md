<img src=".github/github.jpg" alt="Strait" width="100%" />

<h1 align="center">Strait</h1>

<p align="center"><strong>Self-hosted job orchestration for background jobs and workflows.</strong></p>

<p align="center">
  <a href="https://scorecard.dev/viewer/?uri=github.com/strait-dev/strait"><img src="https://api.scorecard.dev/projects/github.com/strait-dev/strait/badge" alt="OpenSSF Scorecard" /></a>
  <a href="https://goreportcard.com/report/github.com/strait-dev/strait"><img src="https://goreportcard.com/badge/github.com/strait-dev/strait" alt="Go Report Card" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache%202.0-blue.svg" alt="License: Apache 2.0" /></a>
</p>

Strait runs background jobs and multi-step pipelines. It is one Go binary backed by PostgreSQL 19
and Redis, and you run it yourself. Your job code stays in your own infrastructure: Strait calls
an HTTP endpoint you expose, or streams the run to a worker you connect over gRPC.

- **Runs you can follow.** Each run moves from `queued` to `completed`, or to `dead_letter` when
  its retries run out, with a timeline, live streaming, and replay.
- **Pipelines.** Multi-step graphs with branching, parallel steps, sub-pipelines, human approvals,
  and steps that undo finished work after a failure.
- **Starts.** API triggers, cron schedules with timezones, and events from other systems.
- **Resilience.** Retry backoff, per-endpoint circuit breakers, concurrency limits, usage limits,
  and cost budgets.
- **Operations.** OpenTelemetry traces, Prometheus metrics, structured logs, an audit record per
  project, log drains, and optional ClickHouse analytics.

## 5 minute start

You need Docker with Compose 2.20 or later, Git, `make`, `curl`, and `jq`. The first start builds the server
image, which takes a few minutes.

```bash
git clone https://github.com/strait-dev/strait.git
cd strait
make dev
```

The local stack serves the API on `http://localhost:8080` and accepts this development secret.
Create a project and a job, then trigger a run:

```bash
export STRAIT=http://localhost:8080
export AUTH="Authorization: Bearer local-dev-internal-secret-change-me"

PROJECT_ID=$(curl -sS "$STRAIT/v1/projects" -H "$AUTH" -H "Content-Type: application/json" \
  -d '{"org_id": "local-org", "name": "Local Project"}' | jq -r .id)

JOB_ID=$(curl -sS "$STRAIT/v1/jobs" -H "$AUTH" -H "Content-Type: application/json" \
  -d "{\"project_id\": \"$PROJECT_ID\", \"name\": \"Hello\", \"slug\": \"hello\", \"endpoint_url\": \"https://httpbin.org/post\"}" | jq -r .id)

RUN_ID=$(curl -sS "$STRAIT/v1/jobs/$JOB_ID/trigger" -H "$AUTH" -H "Content-Type: application/json" \
  -d '{"payload": {"greeting": "hello"}}' | jq -r .id)

sleep 3
curl -sS "$STRAIT/v1/runs/$RUN_ID" -H "$AUTH" | jq .status
```

The last command prints `"completed"`. `make dev-reset` stops the stack and removes its data.

Next: point a job at your own endpoint with the [quickstart](apps/docs/quickstart.mdx), or run the
stack with its dashboard and generated secrets with `make selfhost` ([SELFHOST.md](SELFHOST.md)).
Signing up in the dashboard sends mail, so it needs a Resend key.

## Where each thing lives

| Path | Holds |
|---|---|
| [`apps/strait/`](apps/strait/README.md) | The Go server: API, executor, scheduler, worker plane |
| `apps/strait/internal/` | The server's modules, each with a `README.md` |
| `apps/strait/migrations/` | SQL migrations, embedded in the binary |
| `apps/strait/proto/` | The worker protocol |
| [`apps/strait/specs/`](apps/strait/specs/README.md) | TLA+ models of the concurrent parts |
| `apps/strait/monitoring/` | Prometheus rules and Grafana dashboards |
| [`apps/app/`](apps/app/README.md) | The web dashboard |
| [`apps/docs/`](apps/docs/README.md) | The user docs (Mintlify) |
| `packages/` | Shared TypeScript config and repository scripts |
| `docker-compose.*.yml` | The local and self-host stacks |
| `.github/workflows/` | CI |

SDKs and tools live in their own repositories:
[TypeScript](https://github.com/strait-dev/strait-ts),
[Python](https://github.com/strait-dev/strait-python),
[Go](https://github.com/strait-dev/strait-go),
[Ruby](https://github.com/strait-dev/strait-ruby),
[Rust](https://github.com/strait-dev/strait-rust),
the [CLI](https://github.com/strait-dev/cli), and the [MCP server](https://github.com/strait-dev/mcp).

## Guides

### Using Strait

- Start: [introduction](apps/docs/introduction.mdx),
  [choose your path](apps/docs/choose-your-path.mdx),
  [set up a project](apps/docs/guides/project-setup.mdx),
  [create a production job](apps/docs/guides/production-job.mdx),
  [use the dashboard](apps/docs/guides/dashboard.mdx),
  [SDK integration](apps/docs/guides/sdk-integration.mdx)
- Runs: [inspect runs and logs](apps/docs/guides/inspect-runs.mdx),
  [handle failed runs](apps/docs/guides/handle-failed-runs.mdx),
  [idempotency](apps/docs/guides/idempotency.mdx),
  [private workers](apps/docs/guides/private-workers.mdx),
  [pipeline approvals](apps/docs/guides/pipeline-approvals.mdx)
- Events: [webhooks and event sources](apps/docs/guides/webhooks-and-events.mdx),
  [event triggers](apps/docs/guides/event-triggers.mdx)
- Security: [authentication](apps/docs/guides/authentication.mdx),
  [RBAC](apps/docs/guides/rbac.mdx), [security](apps/docs/guides/security.mdx),
  [audit events](apps/docs/guides/audit-events.mdx)
- Operating: [self-hosting](apps/docs/guides/self-hosting.mdx),
  [deployment](apps/docs/guides/deployment.mdx),
  [backup and restore](apps/docs/guides/self-host-backup-restore.mdx),
  [upgrades](apps/docs/guides/self-host-upgrades.mdx)
- Troubleshooting: [start here](apps/docs/guides/troubleshooting.mdx),
  [run failed](apps/docs/guides/troubleshooting-run-failed.mdx),
  [run stuck queued](apps/docs/guides/troubleshooting-runs-queued.mdx),
  [private worker disconnected](apps/docs/guides/troubleshooting-private-worker.mdx),
  [webhook not delivered](apps/docs/guides/troubleshooting-webhooks.mdx),
  [event trigger not resuming](apps/docs/guides/troubleshooting-event-triggers.mdx),
  [health check failing](apps/docs/guides/troubleshooting-self-host-health.mdx)
- Reference: [API](apps/docs/api-reference/overview.mdx), [SDKs](apps/docs/sdks/overview.mdx),
  [environment variables](apps/docs/configuration/environment-variables.mdx)

### Working on Strait

- First: [contributing](CONTRIBUTING.md), the [operating guide](AGENTS.md) for every contributor
  and agent, [local setup](apps/strait/docs/contributing/local-setup.md)
- Design: [architecture](ARCHITECTURE.md), [glossary](GLOSSARY.md),
  [overview](apps/strait/docs/architecture/overview.md),
  [run lifecycle](apps/strait/docs/architecture/run-lifecycle.md),
  [data and tenancy](apps/strait/docs/architecture/data-and-tenancy.md),
  [security](apps/strait/docs/architecture/security.md),
  [usage and limits](apps/strait/docs/architecture/usage-and-limits.md),
  [cache consistency](apps/strait/docs/cache-strong-consistency.md),
  [brand and UI](DESIGN.md)
- Changing: [planning](apps/strait/docs/contributing/planning.md),
  [module READMEs](apps/strait/docs/contributing/module-readme.md),
  [migrations](apps/strait/docs/contributing/migrations.md),
  [dependencies](apps/strait/docs/contributing/dependencies.md),
  [releases](apps/strait/docs/contributing/releases.md)
- Proving: [testing](apps/strait/docs/testing.md),
  [mutation testing](apps/strait/docs/mutation-testing.md),
  [capacity](apps/strait/docs/perf/capacity.md)

## Support and security

Use [GitHub Discussions](https://github.com/strait-dev/strait/discussions) for questions, setup
help, and design discussion. Use [GitHub Issues](https://github.com/strait-dev/strait/issues) for
reproducible bugs and public feature requests.

Do not open public issues for vulnerabilities, exposed credentials, or reports that include private
data. Email security reports to [security@strait.dev](mailto:security@strait.dev). See
[SECURITY.md](SECURITY.md) for the disclosure process and response targets.

## License

[Apache License 2.0](LICENSE).
