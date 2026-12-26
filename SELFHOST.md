# Self-Hosting Strait

This guide is for running Strait yourself. Use it for local evaluation, residency control, air-gapped operation, or direct ownership of PostgreSQL, Redis, and the Strait process. To try Strait with the SDK first, start with the [quickstart](apps/docs/quickstart.mdx).

Strait runs as a single Go binary alongside PostgreSQL and Redis. The fastest way to stand up the full stack on one host:

## Prerequisites

- Docker Engine with Docker Compose 2.20 or later
- Git
- A POSIX-compatible shell and `openssl`
- Free ports `3000` and `8080` on the host, or adjust the Compose files before starting

Strait is self-hosted only. You do not need an account with anyone to run the stack.

## Quick Start

```bash
git clone https://github.com/strait-dev/strait.git
cd strait
make selfhost
```

`make selfhost` runs `packages/scripts/selfhost-init.sh`, which writes the secrets and the
[session key](#session-key) to `.env.selfhost` and keeps those you have. It then starts the API, dashboard, PostgreSQL, and Redis via `docker-compose.base.yml` plus `docker-compose.selfhost.yml`. The server and dashboard images are built from your checkout, so the first start takes a few minutes. Then check the API and open the dashboard:

```bash
curl http://localhost:8080/health
# {"status":"ok","version":"...","timestamp":"..."}
# (build details are only returned with a valid X-Internal-Secret header)

open http://localhost:3000
```

To run images you already have instead of building, for example ones built on another machine for an
air-gapped host, name them and turn the build off in `.env.selfhost`:

```bash
STRAIT_IMAGE=registry.example.com/strait:your-tag
STRAIT_APP_IMAGE=registry.example.com/strait-app:your-tag
STRAIT_PULL_POLICY=missing
```

The dashboard is served at `http://localhost:3000` and the API at `http://localhost:8080`. The stack
sets the API's `CORS_ALLOWED_ORIGINS` to the dashboard origin, so only the dashboard may call the API
from a browser. If you serve the dashboard from another address, for example behind a TLS proxy, set
`DASHBOARD_ORIGIN=https://dashboard.example.com` in `.env.selfhost`. It sets the dashboard's
`BETTER_AUTH_URL` and the API's `CORS_ALLOWED_ORIGINS` together. To allow more than one origin, set `CORS_ALLOWED_ORIGINS` itself to a comma-separated list; it overrides `DASHBOARD_ORIGIN` for the API.

Sign-up and password mail go through Resend. Set `RESEND_API_KEY` and `RESEND_FROM_EMAIL` in
`.env.selfhost`; both reach the dashboard and the API. Without a real key no verification mail is sent, so nobody can sign in to the
dashboard. `RESEND_FROM_EMAIL` is the from address for the dashboard's mail and the API's notification
email, on a domain verified in your Resend account. It has no default: with a real key and no address,
the API refuses to start, and the dashboard logs `email_config_invalid` once at startup and fails each email with an error that names the setting. The API
works without any of this.

Any other server setting, such as `RATE_LIMIT_REQUESTS` or the sign-in settings `OIDC_*`, goes in `.env.selfhost` too, and reaches the API. The stack decides the database and
Redis addresses, `PORT`, `MIGRATION_MODE`, and `ALLOW_PRIVATE_ENDPOINTS` (always `false`) itself, and
never passes `STRAIT_ENV`, so the API runs as production. See
[Configuration](apps/docs/guides/self-hosting.mdx#configuration).

The API also gets the variables its libraries read when you set them: `HTTP_PROXY`, `HTTPS_PROXY`,
and `NO_PROXY` (either case), `SSL_CERT_FILE` and `SSL_CERT_DIR`, the `OTEL_EXPORTER_OTLP_*` headers,
timeout, compression, and certificates, `OTEL_RESOURCE_ATTRIBUTES`, the AWS SDK settings, and the Go
runtime's `GOMEMLIMIT` and `GOMAXPROCS`. Compose reads the shell that runs it before
`.env.selfhost`, so an exported `HTTPS_PROXY` or `AWS_SECRET_ACCESS_KEY` wins over the file. The
proxy carries calls to your own services only; calls to project URLs never use it.

## Session key

When a person uses the dashboard, the dashboard calls the API as that person. It signs a token for each
call, which lives at most 5 minutes, and the API checks the signature. This needs a key pair:

| Setting | Read by | What it is |
|---|---|---|
| `OIDC_PRIVATE_KEY_PEM` | The dashboard | The private key that signs. The API never gets it. |
| `SESSION_PUBLIC_KEY_PEM` | The API | The public half, which checks the signature. |
| `SESSION_ISSUER` | Both | Who signs. The stack sets it to `DASHBOARD_ORIGIN`, or `http://localhost:3000`. |
| `SESSION_AUDIENCE` | Both | Who the token is for. The stack sets it to `strait-dashboard`. It must differ from `OIDC_AUDIENCE`. |

Both keys are required, and Compose refuses to start without them, also when you start the API alone.
`packages/scripts/selfhost-init.sh` makes the pair and writes it to `.env.selfhost`. It never prints the
private key and never replaces a key that is there. If the file has only the private key, the script adds
the public half. Keep the double quotes, because each value runs over several lines.

If the dashboard and the API run on hosts of their own and the dashboard has an `https` address, you can
set `SESSION_JWKS_URL=https://dashboard.example.com/api/auth/jwks` on the API in place of
`SESSION_PUBLIC_KEY_PEM`. The API takes exactly one of the two, and refuses a key set over `http` from
another host. This stack uses the public key, so leave `SESSION_JWKS_URL` unset here.

To replace the key, delete both values from `.env.selfhost` and run `make selfhost`. Nobody has to sign in again. Calls fail
while one side has the new key and the other the old one.

`INTERNAL_SECRET` is for the people who run this installation. It opens the routes under `/v2/instance`,
and the dashboard uses it for the few calls that no signed-in person can make: the first project of a new
account, the sync of members and roles, and the end of sessions.

## Settings of the dashboard

The dashboard does not read `.env.selfhost` whole. It gets its own settings, the private session key and
`INTERNAL_SECRET`, and none of the server's keys or database passwords. The list is under `strait-app` in
`docker-compose.selfhost.yml`; add a line there for anything else you want the dashboard to see.

A log drain may not point into your network unless you allow it: set
`LOG_DRAIN_ALLOWED_PRIVATE_HOSTS` in `.env.selfhost` to the host names, addresses, or CIDR ranges of
your collectors. It is passed to the API and is empty by default.

Cloud metadata and link-local addresses (`169.254.0.0/16`, `fe80::/10`) are never reachable by a job
endpoint, webhook, notification, or log drain, even if you turn `ALLOW_PRIVATE_ENDPOINTS` on in the
compose file or list them in `LOG_DRAIN_ALLOWED_PRIVATE_HOSTS`. See
[Security](apps/docs/guides/security.mdx#cloud-metadata-and-link-local-addresses).

A database created by Strait `0.1.x` cannot be upgraded in place: the server refuses it. Back it up,
run `make selfhost-reset`, which deletes the data and the secrets, and start again.

A data folder made by the Alpine image of PostgreSQL, which the stack used until this version, needs a dump and restore, because the Debian image sorts text differently. See
[Move From the Alpine Image](apps/docs/guides/self-host-upgrades.mdx#move-from-the-alpine-image).

The first run creates `.env.selfhost` with random secrets, database passwords and the session key. Only your user can read it. Keep that file private and back it up with the database if you intend to keep the deployment. Do not commit it.

Stop or reset:

```bash
make selfhost-down    # stop containers, keep data
make selfhost-reset   # stop and wipe data and secrets
```

A reset deletes `.env.selfhost` only after the database is gone. If Docker Compose cannot remove the stack,
the script says so, keeps the file and exits with an error. The next start makes new secrets and a new
session key.

Strait fails fast when PostgreSQL or Redis is missing or unreachable, or when `INTERNAL_SECRET`, `JWT_SIGNING_KEY`, or `ENCRYPTION_KEY` is not set. The API of this stack also needs the [session key](#session-key). Connect Strait to PostgreSQL directly: only an `api` process may use a transaction-mode pooler.

## Reaching PostgreSQL and Redis

Neither publishes a port on the host: only the services of the stack reach them. For a shell on the
database, run it inside the container:

```bash
docker exec -it strait-postgres psql -U strait strait
```

If a tool on the host needs a connection, publish the port on the loopback address with a Compose
file of your own, here `docker-compose.ports.yml`:

```yaml
services:
  postgres:
    ports:
      - "127.0.0.1:5432:5432"
```

Add it as a third `-f` file to the start command:

```bash
docker compose --env-file .env.selfhost -f docker-compose.base.yml -f docker-compose.selfhost.yml \
  -f docker-compose.ports.yml --profile core --profile dashboard up -d
```

Redis has no password, so do not publish it on any other address.

## PostgreSQL settings

`docker-compose.base.yml` starts PostgreSQL with the settings Strait is measured on: `wal_level=replica`, `wal_compression=lz4`, `checkpoint_timeout=15min`, `max_wal_size=4GB`, `random_page_cost=1.1`, `effective_io_concurrency=200`, and `shared_buffers=256MB`. Together they write about 12 KB of WAL per run instead of 15 to 19 KB. The deployment guide gives the measurements.

- `wal_level=replica` is enough for Strait and for physical replicas. Set `wal_level=logical` only if you add a logical replication consumer (a CDC tool, `pg_logical`), at about 22 percent more WAL per run.
- Raise `shared_buffers` to about a quarter of the memory you give PostgreSQL, and `max_wal_size` to the WAL written in 15 minutes, if you run more than a few hundred runs a second.
- At start, Strait logs `postgres setting differs from the recommendation` for each setting that differs. The check never stops the start.

## Analytics

The analytics pages read ClickHouse, and the stack starts without it. Without ClickHouse, jobs, pipelines and workflows work in full, and the analytics pages say that ClickHouse is needed. To add it:

```bash
make selfhost-analytics
```

This adds `CLICKHOUSE_PASSWORD`, `CLICKHOUSE_ENABLED=true` and `CLICKHOUSE_EXPORT_ENABLED=true` to `.env.selfhost`, and starts a `clickhouse` service with at most 2 GB of memory and a volume of its own. It publishes no port. The other `make selfhost` commands leave it running.

To use a ClickHouse you already have, set `CLICKHOUSE_URL` and the two switches in `.env.selfhost` and run `make selfhost`. Only runs that finish while the export is on reach ClickHouse. See [ClickHouse Analytics](apps/docs/concepts/clickhouse-analytics.mdx).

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
make selfhost-split           # start one api, engine, and gateway process instead of one server
make selfhost-observability   # start with Prometheus
make selfhost-down            # stop containers and keep volumes
make selfhost-reset           # delete volumes and regenerate secrets on next start
```

Back up PostgreSQL before upgrades or host maintenance. The helper script writes compressed dumps and removes backups older than 30 days:

```bash
./packages/scripts/selfhost-backup.sh
```

For production, put TLS termination, authentication, firewalling, and backups under your own infrastructure controls. You own the stack: the Strait maintainers have no access to your databases or hosts.

## Support

Use [GitHub Discussions](https://github.com/strait-dev/strait/discussions) for self-hosting questions and setup help. Use [GitHub Issues](https://github.com/strait-dev/strait/issues) for reproducible bugs. Do not post secrets, `.env.selfhost`, database dumps, API keys, or customer payloads publicly.

Report security issues privately by emailing [security@strait.dev](mailto:security@strait.dev). See [SECURITY.md](SECURITY.md).

## Full Guide

The complete self-hosting guide lives in the docs and is the canonical reference:

**https://docs.strait.dev/guides/self-hosting**

It covers dependencies, configuration, the dashboard, the first job, upgrading, and backups. For production scaling and region strategy, see https://docs.strait.dev/guides/deployment. For local development setup, see [CONTRIBUTING.md](CONTRIBUTING.md).
