# packages/scripts

Shell scripts for self-hosted Strait deployments.

## Source Of Truth

These scripts are called by root Makefile targets. User-facing setup and backup instructions live in [SELFHOST.md](../../SELFHOST.md).

## Files

| Script | Purpose |
|--------|---------|
| `selfhost-init.sh` | Checks for Docker and `openssl`, writes `.env.selfhost` with random secrets and the key pair of the dashboard's session tokens, and prints the next steps. A value that is there is kept, the file is readable by its owner only, and the private key is never printed. `--analytics` adds the settings of the stack's ClickHouse. `--reset` removes the stack with its volumes and then the file; when Docker Compose fails it keeps the file and exits with an error. |
| `selfhost-backup.sh` | Dumps the Strait Postgres database via `pg_dump`, compresses it with gzip, and removes backups older than 30 days. When a dump fails it exits with an error, writes no backup, and removes none. Configurable via `BACKUP_DIR` and `CONTAINER` env vars. |

## Usage

Called by Makefile targets:

```bash
make selfhost              # runs selfhost-init.sh then starts the full compose stack
make selfhost-core         # runs selfhost-init.sh then starts the API-only stack
make selfhost-split        # runs selfhost-init.sh then starts one process per mode
make selfhost-observability # runs selfhost-init.sh then starts the stack with Prometheus
make selfhost-analytics    # runs selfhost-init.sh --analytics then starts the stack with ClickHouse
make selfhost-reset        # runs selfhost-init.sh --reset
```

`selfhost-backup.sh` is intended for cron scheduling:

```text
0 3 * * * cd /path/to/strait && ./packages/scripts/selfhost-backup.sh
```

Referenced by:
- `Makefile` (`selfhost`, `selfhost-core`, `selfhost-split`, `selfhost-observability`, `selfhost-analytics`, `selfhost-reset` targets)
- `SELFHOST.md` (self-host guide)
- `docker-compose.selfhost.yml` (inline required-env-var error messages -- `${VAR:?run ./packages/scripts/selfhost-init.sh}` -- shown if `.env.selfhost` hasn't been generated yet)

## Validation

```bash
shellcheck packages/scripts/*.sh
cd apps/docs && bun run lint
```

If `shellcheck` is not installed locally, run the self-host flow before committing script changes:

```bash
make selfhost
make selfhost-down
```
