# Local setup

Run the Go server on your machine against local Postgres and Redis. The full env var
list is in `.env.example` at the repo root; the self-host stack is
`docker-compose.selfhost.yml`, also at the root.

## Steps

1. Start the dependencies (PostgreSQL 19, Redis 8) from
   `apps/strait/docker-compose.yml`:

   ```bash
   cd apps/strait && docker compose up -d
   ```

   Done when `docker compose ps` shows every service running. A `pgdata` volume from before the move
   to the Debian image of PostgreSQL sorts text in another order: drop it once with `make dev-reset`
   from the repo root, which also deletes the local data.

2. Export the required env vars. `INTERNAL_SECRET` and `JWT_SIGNING_KEY` need 32 or more
   characters each, and `ENCRYPTION_KEY` is 32 random bytes in base64
   (`openssl rand -base64 32`):

   ```bash
   export DATABASE_URL=postgres://strait:strait@localhost:15432/strait?sslmode=disable
   export REDIS_URL=redis://localhost:16379
   export INTERNAL_SECRET=<32+ chars>
   export JWT_SIGNING_KEY=<32+ chars>
   export ENCRYPTION_KEY=<base64 of 32 bytes>
   ```

3. Run the server in `all` mode. Migrations are embedded and applied on startup:

   ```bash
   cd apps/strait && go run ./cmd/strait --mode all
   ```

   Done when the log shows the API listening and no startup gate failed.

4. Install the git hooks once per clone:

   ```bash
   lefthook install
   ```

   Done when it exits 0. The hooks then run on every commit and push.

## What the hooks run

The groups live in `lefthook.yml`:

- `pre-commit`, in parallel: gitleaks on staged files, and Biome format and check on
  `*.{ts,tsx,js,jsx,mjs,cjs,json,jsonc,css}`.
- `pre-push`, in parallel on every branch: gitleaks on `origin/master..HEAD`,
  `manypkg:check`, `biome check .`, `typecheck`, `buf lint` when `apps/strait/proto/**`
  changes, and zizmor when GitHub workflows or actions change.
- `commit-msg`: Conventional Commits.

No hook builds, tests, or lints Go. Run the validation commands in `AGENTS.md` yourself. CI runs
only part of them on a pull request: the linter and the build when Go changes, and the unit tests of
the changed packages without the race detector. The whole unit suite with the race detector,
integration and crash run [by label](ci.md#labels) or on the release pull request.
