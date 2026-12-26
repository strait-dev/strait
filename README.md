<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/readme-banner-dark.png">
    <img src=".github/readme-banner-light.png" alt="Strait: durable workflows for AI agents and humans" width="100%">
  </picture>
</h1>

<p align="center">
  <a href="https://docs.strait.dev">Docs</a> ·
  <a href="apps/docs/quickstart.mdx">Quickstart</a> ·
  <a href="https://github.com/strait-dev/strait/releases">Releases</a> ·
  <a href="https://github.com/strait-dev/strait/discussions">Discussions</a>
</p>

<p align="center">
  <a href="https://github.com/strait-dev/strait/releases"><img src="https://img.shields.io/github/v/release/strait-dev/strait?label=release&color=FE5722" alt="Latest release" /></a>
  <a href="https://www.npmjs.com/package/@strait/ts"><img src="https://img.shields.io/npm/v/@strait/ts?label=%40strait%2Fts&color=FE5722" alt="@strait/ts on npm" /></a>
  <a href="https://scorecard.dev/viewer/?uri=github.com/strait-dev/strait"><img src="https://api.scorecard.dev/projects/github.com/strait-dev/strait/badge" alt="OpenSSF Scorecard" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-blue.svg" alt="License: Apache 2.0" /></a>
</p>

Strait is an open source durable execution engine. It saves each step of your workflows as it runs, so a run
continues where it stopped after a crash, a restart or a deploy.

You write steps in your own app and run Strait yourself: one Go binary with PostgreSQL and Redis. Strait never
runs your code. It calls your app over HTTP, or sends runs to a worker that connects to it.

```ts
import { defineWorkflow } from "@strait/ts";
import { Schema } from "effect";

export const hello = defineWorkflow(
  {
    slug: "hello",
    input: Schema.Struct({ name: Schema.String }),
    output: Schema.Struct({ greeting: Schema.String }),
  },
  async ({ name }, step) => {
    const greeting = await step.run("compose", () => `Hello, ${name}!`);
    await step.sleep("pause", "5s");
    const message = await step.run("finish", () => `${greeting} Welcome to Strait.`);
    return { greeting: message };
  },
);
```

If the process dies during the pause, the next call reuses the saved `compose` result and goes on from there.

## Quickstart

You need Docker and Node.js 22 or later. You do not need an account or a key.

1. Install the CLI. Other ways to install are in the [CLI docs](apps/docs/cli/overview.mdx).

   ```bash
   brew trust strait-dev/tap
   brew install strait-dev/tap/strait
   ```

2. Create a project. It has the workflow above, a test, and an `AGENTS.md` for coding agents.

   ```bash
   strait init ./hello-app --host express
   cd hello-app
   npm install
   ```

3. Start Strait and your app. This runs the server, PostgreSQL and Redis in Docker.

   ```bash
   strait dev
   ```

4. In a second terminal, run the workflow. It ends with `"status": "completed"` and the greeting.

   ```bash
   strait trigger hello --input '{"name":"Ada"}' --wait
   ```

Next, read [durable workflows](apps/docs/concepts/durable-workflows.mdx), or
[host Strait on your own server](SELFHOST.md).

## What you can run

| Kind | What it is | Use it when |
|---|---|---|
| [Workflow](apps/docs/concepts/durable-workflows.mdx) | A durable function in your code, made of steps | The logic has several steps, waits, or calls to a model or an agent |
| [Job](apps/docs/concepts/jobs.mdx) | One unit of background work | One call does the work: send an email, build a report |
| [Pipeline](apps/docs/concepts/pipelines.mdx) | A fixed graph of steps, made through the API | The graph is configuration, and its steps are existing jobs |

All three start from the API, a [schedule](apps/docs/concepts/scheduling.mdx) or an
[event](apps/docs/concepts/event-sources.mdx), and share the same runs:

- **Retries** with backoff, then a dead letter queue you can inspect and [replay](apps/docs/guides/handle-failed-runs.mdx).
- **Waits** for a time or an [event](apps/docs/guides/wait-for-events.mdx), for days if needed, with no process held
  open. A pipeline can also wait for a [person's approval](apps/docs/concepts/approvals.mdx).
- **Limits** on concurrency, rate, usage and [cost](apps/docs/concepts/cost-budgets.mdx).
- **Records** of each run: a timeline, a live stream, logs, traces, metrics and an [audit log](apps/docs/concepts/audit-logging.mdx).

A step is at least once: the one that was running during a crash can run again, and a saved one does not. Give calls
that must not repeat an [idempotency key](apps/docs/guides/idempotency.mdx).

## Documentation

| You want to | Read |
|---|---|
| Use Strait | [docs.strait.dev](https://docs.strait.dev), written in [`apps/docs/`](apps/docs/introduction.mdx) |
| Write workflows and jobs in TypeScript | [TypeScript SDK](apps/docs/sdks/typescript.mdx) |
| Call the API from another language | [API reference](apps/docs/api-reference/overview.mdx), [other languages](apps/docs/sdks/other-languages.mdx) |
| Host Strait | [SELFHOST.md](SELFHOST.md), [deployment](apps/docs/guides/deployment.mdx), [environment variables](apps/docs/configuration/environment-variables.mdx) |
| Fix a problem | [Troubleshooting](apps/docs/guides/troubleshooting.mdx) |
| Understand how the server works | [ARCHITECTURE.md](ARCHITECTURE.md), [GLOSSARY.md](GLOSSARY.md) |
| Change the code | [CONTRIBUTING.md](CONTRIBUTING.md), then [AGENTS.md](AGENTS.md), the rules for people and coding agents |

## Repository

| Path | Holds |
|---|---|
| [`apps/strait/`](apps/strait/README.md) | The Go server. Each module in `internal/` has a `README.md` |
| [`apps/strait/specs/`](apps/strait/specs/README.md) | TLA+ models of the concurrent parts |
| [`apps/app/`](apps/app/README.md) | The dashboard |
| [`apps/docs/`](apps/docs/README.md) | The user docs |
| `packages/` | Shared TypeScript config and scripts |

The [TypeScript SDK](https://github.com/strait-dev/strait-ts) and the [CLI](https://github.com/strait-dev/cli) have
their own repositories.

## Support and security

Ask questions in [Discussions](https://github.com/strait-dev/strait/discussions). Report bugs you can reproduce in
[Issues](https://github.com/strait-dev/strait/issues). Report a vulnerability in private to
[security@strait.dev](mailto:security@strait.dev), as [SECURITY.md](SECURITY.md) explains.

## License

[Apache License 2.0](LICENSE)
