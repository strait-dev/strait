# Strait App

Job orchestration management UI built with TanStack Start. Create and monitor jobs, track runs in real time, manage pipelines and schedules, and configure webhooks, events, and log drains.

## Source Of Truth

| Area | Source |
|---|---|
| Routes | `src/routes/` |
| API client and server functions | `src/lib/api-client.server.ts`, `src/hooks/api/` |
| Paths and shapes of the API | `src/lib/api/schema.d.ts`, generated with `bun run generate:api` |
| Calls that use the internal secret | `src/lib/instance-api.server.ts` |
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
  -e INTERNAL_SECRET=<same-value-as-the-api> \
  -e SESSION_ISSUER=http://localhost:3000 \
  -e SESSION_AUDIENCE=strait-dashboard \
  -e OIDC_PRIVATE_KEY_PEM="$(cat session-key.pem)" \
  strait-app
```

`session-key.pem` comes from `openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048`.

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
| `INTERNAL_SECRET` | Same value as the API. See [What uses the internal secret](#what-uses-the-internal-secret). |
| `SESSION_ISSUER` / `SESSION_AUDIENCE` / `OIDC_PRIVATE_KEY_PEM` | Session tokens. Without them the dashboard cannot call the API for anyone. |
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
| Recharts (via @setluca/ui) | Dashboard charts |
| Biome | Linting and formatting |

## Design

The components, fonts and base tokens come from `@setluca/ui`, imported one module at a time
(`@setluca/ui/components/button`). Its reference is `node_modules/@setluca/ui/llms-full.txt`. The Strait brand sits on
top of its tokens in `src/styles.css`, and `public/` holds the logo and the icons.

- Dark is the default. A theme that a person picks is kept.
- Orange (`brand-solid`, `--brand`) is for the logo, the one main action of a page, and work that is running. Its text is
  black: white on it is too weak to read.
- Status goes through `StatusBadge`, which always has a word. `enabled` is for a thing that is on, `active` for one that is
  running now.
- Charts color an outcome with `chart-positive`, `chart-negative`, `chart-caution` or `chart-neutral`, and everything
  else with the ink ramp `chart-1` to `chart-5`.
- Text is Inter, with the sizes and weights of the library (`text-h1`, `text-title`, `text-section-title`, `text-description`).
  Geist Mono is only for code, IDs, addresses and cron. A plain value next to a label is in Inter.
- A page starts with `PageHeading`: its name, one sentence, and its buttons with the main one last.
- A row of a table has one menu, from `createActionsColumn`. A table with no rows shows `TableEmpty`, which offers to
  clear the filters when they are the reason.
- A page belongs to a group of the menu in `src/components/common/sidebar-commands.ts`, which also feeds the command
  palette.
- Tables use `useAppReactTable`. A table that gets its pages from the API sets `manualPagination`, or only the first ten
  rows show.

## Project Structure

```text
src/
  routes/            File-based routing (TanStack Router)
    (auth)/           Unauthenticated routes (login, signup, SSO, 2FA, magic link, device, passkeys)
      oauth/           OAuth authorize/callback routes
    api/               Backend-style route handlers
      auth/            Better Auth catch-all handler and JWKS endpoint
    app/               Authenticated app shell
      dlq/            Dead letters
      event-triggers/  What an event from a source starts
      events/         Events that came in
      jobs/            Job list + detail
      log-drains/      Where the logs of runs are sent
      org/             Organization settings
      projects/        Project settings
        $projectId/     Per-project settings routes
      runs/            Run list + detail
      schedules/       Schedule list + detail
      settings/        User/account settings
      waits/           Runs that wait for an event
      webhooks/        Webhook subscriptions and the project's webhook secret
      pipelines/       Pipeline list + detail
    invitation/       Org invitation accept flow
  components/         UI components organized by domain
    (auth)/            Auth form components
    (settings)/        Settings page components
    common/            Sidebar, error states, skeletons, theme toggle
    dashboard/         Dashboard charts, detail sheets, status badge
    events/            Events, waits and event triggers
    help/              Feedback and help dialogs that link to GitHub and the docs
    jobs/              Job create/edit dialog
    log-drains/        Log drain dialog
    organization/      Org creation, switching
    project/           Project creation, settings, switcher
    providers/         PostHog provider
    runs/              What the run pages share: target, replay, the block of each kind
    schedules/         Schedule form, pause dialog, and the schedules of a target
    tables/            Column definitions for data tables
    pipelines/         Pipeline create/edit dialog
  hooks/              Server functions + TanStack Query hooks
    api/               Entity hooks (jobs, runs, events, webhooks, etc.)
    analytics/         Analytics/PostHog event hooks
    auth/              Auth hooks (account, org, members, permissions)
    (top-level files)  Shared hook utilities (query keys, table pagination, hydration)
  lib/                Shared utilities
    api/                 Generated API types, the types of a call, and what the API does not have yet
    api-client.server  Server-only HTTP client for the Go API, as the signed-in person
    instance-api.server  The few calls that use the internal secret
    session-token.server  Signs the session token of each call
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
    project-role.ts            Asks the API what the signed-in person may do in a project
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
| `bun run db:migrate` | Run Better Auth database migrations, then the changes to rows in `scripts/data-migrations.ts`, each once |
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
| `INTERNAL_SECRET` | Shared secret for the calls in `src/lib/instance-api.server.ts` only |
| `SESSION_ISSUER` / `SESSION_AUDIENCE` | Session tokens for the Go API, signed with `OIDC_PRIVATE_KEY_PEM`. Required, and match the backend values |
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
| `OAUTH_APPS_ENABLED` | `true` lets other apps ask a person for access to their account (sign-in with Strait). Off by default: the Go API takes none of their tokens yet |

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

The `authMiddleware` validates sessions and attaches `user`, `session`, and `activeOrganizationId` to server function context. Server functions check organization membership and that the project belongs to the organization (`require-access.ts`), then call the Go API as the person. The Go API decides what their project role allows. The Go API makes the person who creates a project its admin, and switching the active project requires project membership. What a page offers comes from the permissions that `GET /v2/me` tells the person about themselves in the project.

A sign-in with a provider joins the account with the same email only when the provider and the
dashboard have both verified that email. Without a verified email there is no new account and no
session. `CLOSED_PATHS` in `src/lib/auth.server.ts` lists the routes of Better Auth that a browser
cannot call.

The first link that proves an email (the one of the sign-up, or a magic link) ends what the account
collected before it, in one transaction: its sign-ins with a provider, passkeys, two-factor settings,
sessions and password. The password stays when the link is opened in the browser that signed up, which a signed
cookie tells for a day after the sign-up. Any other browser is led to the page that sets a new
password. The code is `src/lib/email-proof.server.ts`.

The two-factor code is asked only after a password, and not after a magic link, a passkey, Google or
GitHub.

Other apps that ask a person for access are off unless `OAUTH_APPS_ENABLED` is `true`. While it is off, the
OAuth provider of Better Auth has no routes (`src/lib/oauth-apps.server.ts`): registering an app, authorize, consent,
token, userinfo and the metadata at `/.well-known` answer like a path that does not exist, and `/oauth/consent` shows
not found. Sign-in with Google or GitHub and the session tokens for the Go API do not change. Settings shows
"Authorized apps" only while apps are on or the person still has one, so it can be revoked.

Revoking an app in Settings ends its consent, its access tokens and its refresh tokens in one transaction. A token
that the provider makes for a person who no longer lets the app in, from a code or a refresh token issued before, is
refused and ended (`requireConsent`). A person who is not signed in is sent to the consent page, which keeps the signed
query through the sign-in and back.

When another app asks for access (`/oauth/consent`), the server reads the app from the database and shows
the page only when the app is on and registered the redirect address of the request. The page shows the host of that
address and every scope in plain words (`SCOPE_DESCRIPTIONS`). It reads the query as it is in the address, because the
OAuth provider signed it. The code is `src/lib/oauth-consent.server.ts`. The access tokens are opaque, and the Go API
does not take them.

The page that approves a CLI sign-in (`/device`) names the project and the organization of the API key and lists its
permissions (`src/lib/cli-key-permissions.ts`, the same as in the Go API). The approval is for the project that the page
named: it stops when another project was opened in between.

### What the Go API is told

`src/lib/strait-access.server.ts` sends the Go API what it needs from sign-in, wired in
`src/lib/auth.server.ts`:

- Organization membership. A removal is sent before it happens and stops it when it fails. After
  every change the whole list is sent. The calls about one organization go out one after the other
  over every process of the dashboard, under a PostgreSQL advisory lock, and the list is read when
  the turn comes. Each call says in `read_at` when the database was read, by the clock of PostgreSQL,
  so that the API can refuse one that arrives late. After such a refusal (409) the database is read
  again and the new list is sent. A call that fails is followed by new tries for about three hours,
  as long as the process runs.
- Ended sessions, before the session row is deleted, when session tokens are configured.

Organizations that existed before this, or that drifted, are sent in one run:

```bash
bun scripts/sync-organization-members.ts
```

### How a person calls the Go API

Every call for a signed-in person goes through `src/lib/api-client.server.ts`, downloads and
streams included. It reads the session of the request again, signs a session token for it
(`src/lib/session-token.server.ts`) and sends that as the bearer token:

- No session, or no session token settings, means no call. There is no fallback to the internal
  secret.
- A token is signed for one call, lives at most 5 minutes, never longer than the session, and is
  kept nowhere. It never reaches the browser.
- The token names the user's active project, which the API uses when a request sends no
  `X-Project-Id`.

### Where the types of a call come from

`apiRequest` and `apiEffect` take a method and a path, and read the types of the path values, the
query, the body and the answer from `src/lib/api/schema.d.ts`. A call names no type of its own:

```ts
const jobs = await apiRequest("GET", "/v2/jobs", { query: { limit: 20 } });
```

No file holds a shape of the API by hand. When the document lacks something, change the document and
run `bun run generate:api`. `src/lib/__tests__/typed-client-policy.test.ts` refuses an old path, a
path built by hand, a hand-written shape, and a type named at a call.

### Ids

The API names a thing by its kind and a suffix, such as `run_01k...`, and the dashboard stores and
sends that form. `src/lib/public-id.ts` turns a bare UUID, which rows and bookmarks from before have,
into it: `user.activeProjectId` when a session is read, the ids of the `project` table, the address
of a detail page, and `target` in the address of a list. A data migration rewrites the stored
project ids once. The ids of people and organizations have no prefix.

### What uses the internal secret

`src/lib/instance-api.server.ts` is the only module that reads `INTERNAL_SECRET`, and
`INSTANCE_CALLS` lists its calls, each with the reason why the token of a person cannot make it:

- the first project of a new account, created before a session exists;
- the members of an organization, which the API builds the rights of people from;
- the end of sessions, whose tokens must stop working.

A unit test (`src/lib/__tests__/internal-secret-policy.test.ts`) fails when another file uses the
secret, when the list changes, and when a call has no reason.

### What an organization role opens

Only an owner or admin of the organization creates projects and reads the usage of the organization,
with or without a role in a project. The dashboard hides both from everyone else with
`useOrganizationRole` and `readsOrganizationUsage`, and its server functions and the API check the
role again.

### Data Fetching

Server functions use Effect for typed error handling, consumed via TanStack Query. See `src/hooks/` for examples.

### Live updates

A page shows a change without a reload and without asking on a timer. `src/lib/live-updates.ts`
opens one stream for each visible tab at `/api/live`, and that route passes
`GET /v2/activity/stream` of the API through with the token of the signed-in person. The token stays
on the server.

- An update only says that something changed. The page reads the data again through its own queries,
  so an update never puts data on a page. A repeat, which has the same `event_id`, is dropped.
- The stream has no replay. Each time it opens, everything that can change is read again.
- The first 10 changes of runs and approvals are read at once, half a second apart at most. After
  that one read is allowed every 4 seconds, which keeps a busy project under the request limit. Dead
  letters, waits, schedules and the counts are read at most every 5 seconds, costs and charts at most
  once a minute.
- While the stream is down the pages ask once a minute, and the stream is tried again after a random
  wait that grows to a minute. A hidden tab holds no stream and asks for nothing.
- An update about an approval (`table` is `approvals`) reads only the approvals again, because its
  run may not have moved.

Do not give a query its own `refetchInterval`: a unit test refuses it.

### Workspace Dependencies

| Package | Path | Purpose |
|---|---|---|
| `@setluca/ui` | npm package | Shared component library (Tailwind v4, Base UI) |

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
