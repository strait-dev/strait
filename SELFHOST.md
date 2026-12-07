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

The first run creates `.env.selfhost` with random secrets. Keep that file private and back it up with the database if you intend to keep the deployment. Do not commit it.

Stop or reset:

```bash
make selfhost-down    # stop containers, keep data
make selfhost-reset   # stop and wipe data and secrets
```

Strait fails fast when PostgreSQL or Redis is missing or unreachable, or when `INTERNAL_SECRET`, `JWT_SIGNING_KEY`, or `ENCRYPTION_KEY` is not set. If Strait reaches PostgreSQL through a transaction-mode pooler, also set `DATABASE_DIRECT_URL` to a direct connection for the event relay.

## Audit logs of deleted projects

A deleted project is purged 30 days after the delete. Its audit log is kept unless you give Strait
a second database connection, as the `strait_purge` role. Migrations create that role with no
login. With the stack running:

```bash
PASSWORD=$(openssl rand -hex 24)
docker exec strait-postgres psql -U strait strait \
  -c "ALTER ROLE strait_purge LOGIN PASSWORD '$PASSWORD'"
echo "DATABASE_PURGE_URL=postgres://strait_purge:$PASSWORD@postgres:5432/strait?sslmode=disable" >> .env.selfhost
make selfhost
```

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
