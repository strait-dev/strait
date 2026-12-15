# Strait App

Job orchestration management UI built with TanStack Start. Create and monitor jobs, track runs in real time, manage pipelines and schedules, configure webhooks, and view logs.

## Source Of Truth

| Area | Source |
|---|---|
| Routes | `src/routes/` |
| API client and server functions | `src/lib/api-client.server.ts`, `src/hooks/api/` |
| Auth | `src/lib/auth.server.ts` |
| Status labels and UI constants | `src/lib/status/` |
| E2E tests | `e2e/` |
| Customer docs | `../docs/` |

## Quick Start (local development)

```bash
# Install dependencies (from repo root)
bun install

# Start development server
cd apps/app
bun dev
```

The app runs at `http://localhost:5173`.

## Deploy

The dashboard is a Node server. Docker is the supported way to run it: the
image works on any host that can run a container, such as a VPS, k8s, Render,
Railway, Fly.io, or Cloud Run.

`bun run build` writes the server to `.output/server/index.mjs` and the static
files to `.output/public/`.

```bash
docker build -f apps/app/Dockerfile -t strait-app .
docker run --rm \
  -e AUTH_DATABASE_URL=postgres://user:pass@host:5432/strait \
  -e BETTER_AUTH_URL=http://localhost:3000 \
  -e BETTER_AUTH_SECRET="$(openssl rand -hex 32)" \
  strait-app .output/migrate.mjs
docker run --rm -p 3000:3000 \
  -e AUTH_DATABASE_URL=postgres://user:pass@host:5432/strait \
  -e BETTER_AUTH_URL=http://localhost:3000 \
  -e BETTER_AUTH_SECRET="$(openssl rand -hex 32)" \
  -e STRAIT_API_URL=http://host.docker.internal:8080 \
  strait-app
```

For the full self-hosted stack (API, dashboard, PostgreSQL, and Redis in one
Compose file), see [SELFHOST.md](../../SELFHOST.md).

| Setting | Value |
|---|---|
| Dockerfile | `apps/app/Dockerfile` |
| Server entrypoint | `.output/server/index.mjs` |
| Container command | `.output/server/index.mjs` |

On a host that runs Node without Docker, run `bun run build` and then
`bun start`.

Required environment variables:

| Variable | Notes |
|---|---|
| `AUTH_DATABASE_URL` | PostgreSQL connection string for Better Auth. |
| `BETTER_AUTH_URL` | Public dashboard origin, for example `https://dashboard.example.com`. |
| `BETTER_AUTH_SECRET` | 32+ character random string. Generate with `openssl rand -hex 32`. |
| `STRAIT_API_URL` | Strait API base URL the dashboard server can reach. |
| `OIDC_ISSUER` / `OIDC_AUDIENCE` / `OIDC_PRIVATE_KEY_PEM` | Required for dashboard-issued OIDC tokens. Must match the Go backend public key config. |

Optional variables enable OAuth, email, Sentry, and PostHog. OAuth callback URLs must use the dashboard origin from `BETTER_AUTH_URL`.

## Tech Stack

| Technology | Purpose |
|---|---|
| TanStack Start | React 19 + Vite SSR framework |
| TanStack Router | File-based routing with loaders |
| TanStack Query | Server state management |
| Better Auth | Authentication (PostgreSQL + organization plugin) |
| Effect | Error handling |
| Recharts (via @strait/ui) | Dashboard charts |
| Biome | Linting and formatting |

## Project Structure

```text
src/
  routes/            File-based routing (TanStack Router)
    (auth)/           Unauthenticated routes (login, signup, SSO, 2FA, magic link, device, passkeys)
      oauth/           OAuth authorize/callback routes
    api/               Backend-style route handlers
      auth/            Better Auth catch-all handler and JWKS endpoint
    app/               Authenticated app shell
      dlq/            Failed run review
      events/         Event stream
      jobs/            Job list + detail
      logs/            Log viewer
      org/             Organization settings
      projects/        Project settings
        $projectId/     Per-project settings routes
      runs/            Run list + detail
      schedules/       Schedule list + detail
      settings/        User/account settings
      webhooks/        Webhook management
      pipelines/       Pipeline list + detail
    invitation/       Org invitation accept flow
  components/         UI components organized by domain
    (auth)/            Auth form components
    (settings)/        Settings page components
    common/            Sidebar, error states, skeletons, theme toggle
    dashboard/         Dashboard charts, detail sheets, status badge
    events/            Event and log detail renderers
    help/              Feedback and help dialogs that link to GitHub and the docs
    jobs/              Job create/edit dialog
    organization/      Org creation, switching
    project/           Project creation, settings, switcher
    providers/         PostHog provider
    tables/            Column definitions for data tables
    pipelines/         Pipeline create/edit dialog
  hooks/              Server functions + TanStack Query hooks
    api/               Entity hooks (jobs, runs, events, webhooks, etc.)
    analytics/         Analytics/PostHog event hooks
    auth/              Auth hooks (account, org, members, permissions)
    (top-level files)  Shared hook utilities (query keys, table pagination, hydration)
  lib/                Shared utilities
    api-client.server  Server-only HTTP client for Go API
    effect-api.server  Effect-based API layer with Sentry reporting
    auth.server         Better Auth server instance
    emails               Plain HTML bodies for auth, invitation, and organization emails
    status               Centralized status constants for all entities
    sentry               Sentry initialization and error capture
    kv.server            Upstash Redis KV client
    format               Number and date formatting helpers
  middlewares/        Server function middleware
    auth.ts                    Session validation, attaches user context
    require-access.ts          IDOR protection (org/project ownership checks)
    require-project-scope.ts   Project-scope enforcement
  types/              Ambient type declarations
  utils/              Constants and helpers
```

## Commands

| Command | Description |
|---|---|
| `bun dev` | Start dev server on port 5173 |
| `bun run build` | Production build (Nitro `node-server` output in `.output/`) |
| `bun start` | Start the built Node server |
| `bun run test` | Run Vitest tests |
| `bun run test:watch` | Run tests in watch mode |
| `bun run typecheck` | TypeScript check (tsgo) |
| `bun run biome:lint` | Lint with Biome |
| `bun run generate:api` | Regenerate the typed API client from the Go backend's OpenAPI doc |
| `bun run db:migrate` | Run Better Auth database migrations |
| `bun run db:migrate:dry` | Print pending Better Auth migrations without applying them |
| `bun run db:migrate:bun` | Run Better Auth database migrations with the `bun` runtime (used by the Playwright `webServer`) |
| `bun run e2e:core` | Run backend-backed dashboard E2E tests against a running Go API |
| `bun run run-all` | Biome fix + format + lint + typecheck |
| `bun run knip` | Detect unused code and dependencies |
| `bun run biome:format` / `biome:write` / `biome:fix:unsafe` | Additional Biome format/fix variants |
| `bun run clean` | Remove build output and `node_modules` |
| `bun run preview` | Preview a production build locally |
| `bun run deploy` | Build and upload Sentry sourcemaps |

## Environment Variables

For local development, copy `.env.example` to `apps/app/.env` and keep real
secrets out of git.

| Variable | Purpose |
|---|---|
| `AUTH_DATABASE_URL` | PostgreSQL connection string for the auth database |
| `BETTER_AUTH_URL` | Better Auth base URL |
| `BETTER_AUTH_SECRET` | Better Auth signing secret |
| `STRAIT_API_URL` | Go API backend URL (default: `http://localhost:8080`) |
| `INTERNAL_SECRET` | Shared secret for app-to-backend requests |
| `SESSION_ISSUER` / `SESSION_AUDIENCE` | Session tokens for the Go API, signed with `OIDC_PRIVATE_KEY_PEM`. Match the backend values; leave empty to issue none |
| `VITE_BASE_URL` | Frontend base URL |
| `GOOGLE_CLIENT_ID` / `GOOGLE_CLIENT_SECRET` | Google OAuth |
| `VITE_GOOGLE_CLIENT_ID` | Google One Tap (client-side) |
| `GITHUB_CLIENT_ID` / `GITHUB_CLIENT_SECRET` | GitHub OAuth |
| `RESEND_API_KEY` | Email delivery through Resend |
| `RESEND_FROM_EMAIL` | From address for auth, invitation, and organization emails (the API uses the same variable for notification email). Required when `RESEND_API_KEY` is set to a real key; there is no default |
| `VITE_SENTRY_DSN` | Sentry client-side DSN |
| `VITE_SENTRY_ENVIRONMENT` | Sentry environment tag reported by the client |
| `SENTRY_ORG` | Sentry organization slug, used when uploading sourcemaps |
| `SENTRY_PROJECT` | Sentry project slug, used when uploading sourcemaps |
| `SENTRY_AUTH_TOKEN` | Auth token for the Sentry sourcemap upload step (`bun run deploy`) |
| `VITE_POSTHOG_KEY` / `VITE_POSTHOG_HOST` | PostHog analytics |

## Architecture

### Dual Database

The app connects to two separate PostgreSQL databases:

- **Auth DB** (`AUTH_DATABASE_URL`): managed by Better Auth, stores users, sessions, organizations, members, projects
- **Go Service DB**: managed by the Go backend (`apps/strait/`), stores jobs, runs, events, pipelines

The app never writes to the Go service DB directly. All mutations go through server functions that call the Go API via `STRAIT_API_URL`.

### Browser And Telemetry Hardening

The dashboard server (`src/server.ts` and `src/lib/security-headers.ts`) strips client-supplied
forwarding and `X-Strait-Client-IP` headers, derives the client address from the runtime peer
address, strips server fingerprint headers, marks HTML and JSON responses `no-store`, and applies a
CSP with `frame-ancestors 'none'` plus HSTS when `BETTER_AUTH_URL` uses HTTPS. Better Auth reads
only the sanitized `X-Strait-Client-IP` header for rate limiting.

Sentry and PostHog payloads pass through `src/lib/telemetry-scrub.ts`: URL credentials, token query
parameters, token-bearing path segments, sensitive nested fields, and request data are redacted or
filtered. PostHog session replay is disabled and text and element attributes are masked; identify
calls do not send email addresses or names. Organization invitation list, create, and cancel
server functions require an organization admin.

### Authentication

Better Auth handles authentication with support for multiple providers, passkeys, and 2FA.

The `authMiddleware` validates sessions and attaches `user`, `session`, and `activeOrganizationId` to server function context. Server functions check organization membership, the active project's membership and the exact project role scope through `require-project-scope.ts` before calling the Go API with the internal secret. The organization owner or admin who creates a project is given the project admin role through the project-role bootstrap, and switching the active project requires project membership. UI permission flags come from the project role only; an organization role grants no project permissions by itself.

### What the Go API is told

`src/lib/strait-access.server.ts` sends the Go API what it needs from sign-in, wired in
`src/lib/auth.server.ts`:

- Organization membership. A removal is sent before it happens and stops it when it fails. An
  addition is sent after, and a failure is reported to Sentry. A role change sends the whole
  list and surfaces a failure to the caller.
- Ended sessions, before the session row is deleted, when session tokens are configured.

Organizations that existed before this, or that drifted, are sent in one run:

```bash
bun scripts/sync-organization-members.ts
```

Server functions still call the Go API with `INTERNAL_SECRET`; `issueSessionToken` signs the
token that replaces it. The token names the user's active project, which the API uses when a
request sends no `X-Project-Id`.

### Data Fetching

Server functions use Effect for typed error handling, consumed via TanStack Query. See `src/hooks/` for examples.

### Workspace Dependencies

| Package | Path | Purpose |
|---|---|---|
| `@strait/ui` | npm package | Shared component library (Tailwind v4, Base UI) |

## Validation

Run focused checks before opening a frontend PR:

```bash
cd apps/app
bun run biome:lint
bun run typecheck
bun run test
```

Start the Go API locally, then run `bun run e2e:core` when touching flows that
depend on the backend.
