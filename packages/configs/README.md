# packages/configs

Shared configuration files for Docker-based Strait deployments (both self-hosted and local dev).

## Source Of Truth

These files are mounted by Compose. Keep operational explanations in [SELFHOST.md](../../SELFHOST.md) and [deployment docs](../../apps/docs/guides/deployment.mdx); keep this README focused on what each file does.

## Files

| File | Purpose |
|------|---------|
| `postgres-init.sql` | Postgres bootstrap script that creates the `strait_app` runtime role before migrations run. Mounted into Postgres on first boot. |
| `selfhost-roles.sql` | Gives the self-host stack's `strait_app`, `strait_purge` and `strait_dashboard` roles their passwords and rights. The `strait-roles` service runs it after the migrations. |
| `prometheus.yml` | Optional Prometheus scrape config for the `observability` Compose profile. It reads the internal secret from the file created by the Prometheus container entrypoint. |

## Usage

`docker-compose.base.yml` mounts `postgres-init.sql` and `prometheus.yml`; it is the shared runtime definition. `docker-compose.selfhost.yml` and `apps/strait/docker-compose.yml` are Compose overlays on top of it and are only run together with it. The self-host overlay also mounts `selfhost-roles.sql`.

The root `Makefile` wires this up through two `-f` chains that always include the base file first:

- `DEV_COMPOSE` = `docker compose -f docker-compose.base.yml -f apps/strait/docker-compose.yml` (local development)
- `SELFHOST_COMPOSE` = `docker compose --env-file .env.selfhost -f docker-compose.base.yml -f docker-compose.selfhost.yml` (self-hosted stack)

## Validation

After changing Postgres or Prometheus config, run the relevant stack and docs checks:

```bash
make selfhost
cd apps/docs && bun run lint
```
