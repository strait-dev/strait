# Self-Hosting Strait

This guide is for running Strait yourself. Use it when you need local evaluation, residency control, air-gapped operation, or direct ownership of PostgreSQL, Redis, and the Strait process. If you want the hosted product, start with the [Cloud quickstart](apps/docs/quickstart.mdx).

Strait runs as a single Go binary alongside PostgreSQL and Redis. The fastest way to stand up the full stack on one host:

## Prerequisites

- Docker Engine with Docker Compose v2
- Git
- A POSIX-compatible shell
- Open ports `3000`, `8080`, `5432`, `6379`, and `7376` on the host, or adjust the Compose files before starting

You do not need a Strait Cloud account or hosted control plane to run the stack.

## Quick Start

```bash
git clone https://github.com/strait-dev/strait.git
cd strait
make selfhost
```

`make selfhost` generates secrets and starts the API, dashboard, PostgreSQL, and Redis via `docker-compose.base.yml` plus `docker-compose.selfhost.yml`. Then check the API and open the dashboard:

```bash
curl http://localhost:8080/health
# {"status":"ok","version":"...","timestamp":"..."}
# (build details are only returned with a valid X-Internal-Secret header)

open http://localhost:3000
```

The Compose file needs v2 images of the server and the dashboard. If the version it pins is older,
build both from your checkout:

```bash
docker build -t strait:local apps/strait
docker build -t strait-app:local -f apps/app/Dockerfile .
STRAIT_IMAGE=strait:local STRAIT_APP_IMAGE=strait-app:local make selfhost
```

The first run creates `.env.selfhost` with random secrets and database passwords. Keep that file private and back it up with the database if you intend to keep the deployment. Do not commit it.

Stop or reset:

```bash
make selfhost-down    # stop containers, keep data
make selfhost-reset   # stop and wipe data and secrets
```

Strait fails fast when PostgreSQL or Redis is missing or unreachable, or when `INTERNAL_SECRET`, `JWT_SIGNING_KEY`, or `ENCRYPTION_KEY` is not set. If Strait reaches PostgreSQL through a transaction-mode pooler, also set `DATABASE_DIRECT_URL` to a direct connection for the event relay.

## Database roles

The stack uses four database roles:

| Role | Used by | Can do |
|---|---|---|
| `strait` | Migrations and role setup | Everything; it owns the database. |
| `strait_app` | The Strait server (`DATABASE_URL`) | Read and write rows. It is not a superuser, owns no table, and cannot change or delete audit log entries. |
| `strait_purge` | The server's purge job (`DATABASE_PURGE_URL`) | Delete the audit log of a project that was purged, and nothing else. |
| `strait_dashboard` | The dashboard (`AUTH_DATABASE_URL`) | Own the `strait_dashboard` schema, where the sign-in tables live. It cannot read Strait's tables, and `strait_app` cannot read its schema. |

`packages/scripts/selfhost-init.sh` writes a password for each into `.env.selfhost`, and the
`strait-roles` service applies them after the migrations on every start. On an installation created
without them, run the script once before starting: it adds the missing role passwords and leaves
the others as they are. The owner password of an existing database stays what it was.

`strait_app` reads every project when a session names none, which is how background work runs. See
[tenant isolation](apps/docs/guides/security.mdx#tenant-isolation-in-the-database).

A deleted project is purged 30 days after the delete, and its audit log with it. Place a legal hold
to keep the log, or set `OPERATOR_ALERT_WEBHOOK_URL` to be told of every delete.

## Operations

Useful commands:

```bash
make selfhost                 # start API, dashboard, PostgreSQL, and Redis
make selfhost-core            # start API stack without the dashboard
make selfhost-observability   # start with Prometheus
make selfhost-down            # stop containers and keep volumes
make selfhost-reset           # delete volumes and regenerate secrets on next start
```

Back up PostgreSQL before upgrades or host maintenance. The helper script writes compressed dumps and removes backups older than 30 days:

```bash
./packages/scripts/selfhost-backup.sh
```

For production, put TLS termination, authentication, firewalling, and backups under your own infrastructure controls. The community stack is designed to be owned by the operator; Strait Cloud support does not have access to self-hosted databases or hosts.

## Support

Use [GitHub Discussions](https://github.com/strait-dev/strait/discussions) for self-hosting questions and setup help. Use [GitHub Issues](https://github.com/strait-dev/strait/issues) for reproducible bugs. Do not post secrets, `.env.selfhost`, database dumps, API keys, or customer payloads publicly.

Report security issues privately by emailing [security@strait.dev](mailto:security@strait.dev). See [SECURITY.md](SECURITY.md).

## Full Guide

The complete self-hosting guide lives in the docs and is the canonical reference:

**https://docs.strait.dev/guides/self-hosting**

It covers dependencies, configuration, the dashboard, the first job, upgrading, and backups. For production scaling and region strategy, see https://docs.strait.dev/guides/deployment. For local development setup, see [CONTRIBUTING.md](CONTRIBUTING.md).
