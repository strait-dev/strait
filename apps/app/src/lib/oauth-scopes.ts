/**
 * Single source of truth for OAuth configuration across the app.
 *
 * The scopes are the permissions that the routes of the API ask for, in
 * apps/strait/internal/domain/permissions.go. A test reads that file and fails
 * when a permission is missing here or is gone there.
 */

export const OIDC_KEY_ID = "oidc-rsa-1";
export const OIDC_ALGORITHM = "RS256";

export const OAUTH_LOGIN_PAGE = "/login";
export const OAUTH_CONSENT_PAGE = "/oauth/consent";

export const DEFAULT_REGISTRATION_SCOPES = [
  "openid",
  "profile",
  "jobs:read",
  "runs:read",
  "stats:read",
] as const;

export const OAUTH_CORS_HEADERS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, OPTIONS",
  "Cache-Control": "public, max-age=3600",
} as const;

export const OAUTH_API_CORS_HEADERS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type, Authorization",
  "Access-Control-Max-Age": "86400",
} as const;

/**
 * What another app may ask a person for. `*`, the keys, the roles and the audit
 * log stay with people: the API gives them to no machine either.
 */
export const STRAIT_API_SCOPES = [
  "jobs:read",
  "jobs:write",
  "jobs:trigger",
  "pipelines:read",
  "pipelines:write",
  "pipelines:trigger",
  "workflows:read",
  "workflows:write",
  "workflows:trigger",
  "runs:read",
  "runs:write",
  "dead-letters:read",
  "dead-letters:replay",
  "dead-letters:purge",
  "schedules:read",
  "schedules:write",
  "events:read",
  "events:write",
  "events:send",
  "approvals:read",
  "approvals:decide",
  "environments:read",
  "environments:write",
  "secrets:read",
  "secrets:write",
  "deployments:read",
  "deployments:write",
  "webhooks:read",
  "webhooks:write",
  "notifications:read",
  "notifications:write",
  "log-drains:read",
  "log-drains:write",
  "workers:read",
  "workers:write",
  "workers:connect",
  "usage:read",
  "usage:write",
  "stats:read",
  "projects:read",
  "projects:manage",
] as const;

export const OIDC_STANDARD_SCOPES = [
  "openid",
  "profile",
  "email",
  "offline_access",
] as const;

export const ALL_OAUTH_SCOPES = [
  ...OIDC_STANDARD_SCOPES,
  ...STRAIT_API_SCOPES,
] as const;

const VALID_OAUTH_SCOPES = new Set<string>(ALL_OAUTH_SCOPES);

const SCOPE_SPLIT_RE = /[,\s]+/;

export function parseAndFilterScopes(scopes: unknown): string[] {
  let raw: string[] = [];
  if (typeof scopes === "string") {
    raw = scopes.split(SCOPE_SPLIT_RE).filter(Boolean);
  } else if (Array.isArray(scopes)) {
    raw = scopes.map(String).filter(Boolean);
  }
  return raw.filter((s) => VALID_OAUTH_SCOPES.has(s));
}

export type ScopeLevel = "account" | "read" | "write" | "admin";

/** What each scope gives, in the words that a person reads before they agree. */
export const SCOPE_DESCRIPTIONS: Record<
  string,
  { label: string; description: string; level: ScopeLevel }
> = {
  openid: {
    label: "Know which account is yours",
    description: "Sign you in to the app with the id of your account",
    level: "account",
  },
  profile: {
    label: "View your name and picture",
    description: "View the name and the picture of your account",
    level: "account",
  },
  email: {
    label: "View your email address",
    description: "View your email address and whether it is verified",
    level: "account",
  },
  offline_access: {
    label: "Keep access while you are away",
    description: "Renew its access without asking you again",
    level: "account",
  },
  "jobs:read": {
    label: "View jobs",
    description: "View your jobs and their configurations",
    level: "read",
  },
  "jobs:write": {
    label: "Modify jobs",
    description: "Create, update, and delete jobs",
    level: "write",
  },
  "jobs:trigger": {
    label: "Trigger jobs",
    description: "Trigger job executions manually",
    level: "write",
  },
  "pipelines:read": {
    label: "View pipelines",
    description: "View pipelines and their definitions",
    level: "read",
  },
  "pipelines:write": {
    label: "Modify pipelines",
    description: "Create, update, and delete pipelines",
    level: "write",
  },
  "pipelines:trigger": {
    label: "Trigger pipelines",
    description: "Trigger pipeline executions",
    level: "write",
  },
  "workflows:read": {
    label: "View workflows",
    description: "View workflows and their versions",
    level: "read",
  },
  "workflows:write": {
    label: "Modify workflows",
    description: "Register and change workflows",
    level: "write",
  },
  "workflows:trigger": {
    label: "Trigger workflows",
    description: "Trigger workflow executions",
    level: "write",
  },
  "runs:read": {
    label: "View runs",
    description: "View run history, values, and logs",
    level: "read",
  },
  "runs:write": {
    label: "Modify runs",
    description: "Cancel, pause, or replay runs",
    level: "write",
  },
  "dead-letters:read": {
    label: "View dead letters",
    description: "View runs that used every attempt",
    level: "read",
  },
  "dead-letters:replay": {
    label: "Replay dead letters",
    description: "View hidden dead letters and bring them back",
    level: "write",
  },
  "dead-letters:purge": {
    label: "Purge dead letters",
    description: "Delete dead letters for good",
    level: "admin",
  },
  "schedules:read": {
    label: "View schedules",
    description: "View schedules and their next runs",
    level: "read",
  },
  "schedules:write": {
    label: "Modify schedules",
    description: "Create, pause, and delete schedules",
    level: "write",
  },
  "events:read": {
    label: "View events",
    description: "View events, their sources, and event triggers",
    level: "read",
  },
  "events:write": {
    label: "Modify events",
    description: "Change event sources and event triggers",
    level: "write",
  },
  "events:send": {
    label: "Send events",
    description: "Send events that start runs or end waits",
    level: "write",
  },
  "approvals:read": {
    label: "View approvals",
    description: "View approvals and who may answer them",
    level: "read",
  },
  "approvals:decide": {
    label: "Answer approvals",
    description: "Approve or reject in your name",
    level: "admin",
  },
  "environments:read": {
    label: "View environments",
    description: "View environments and their variables",
    level: "read",
  },
  "environments:write": {
    label: "Modify environments",
    description: "Create, change, and archive environments",
    level: "write",
  },
  "secrets:read": {
    label: "View secrets",
    description: "View secret names (values are never exposed)",
    level: "read",
  },
  "secrets:write": {
    label: "Modify secrets",
    description: "Create and update secrets",
    level: "admin",
  },
  "deployments:read": {
    label: "View deployments",
    description: "View deployments",
    level: "read",
  },
  "deployments:write": {
    label: "Modify deployments",
    description: "Create, promote, and roll back deployments",
    level: "write",
  },
  "webhooks:read": {
    label: "View webhooks",
    description: "View webhook subscriptions and delivery history",
    level: "read",
  },
  "webhooks:write": {
    label: "Modify webhooks",
    description: "Create, update, and delete webhook subscriptions",
    level: "write",
  },
  "notifications:read": {
    label: "View notifications",
    description: "View notification channels and deliveries",
    level: "read",
  },
  "notifications:write": {
    label: "Modify notifications",
    description: "Create, update, and delete notification channels",
    level: "write",
  },
  "log-drains:read": {
    label: "View log drains",
    description: "View where the logs of the project are sent",
    level: "read",
  },
  "log-drains:write": {
    label: "Modify log drains",
    description: "Send the logs of every run to another address",
    level: "admin",
  },
  "workers:read": {
    label: "View workers",
    description: "View connected workers and their tasks",
    level: "read",
  },
  "workers:write": {
    label: "Modify workers",
    description: "Disconnect workers",
    level: "write",
  },
  "workers:connect": {
    label: "Connect workers",
    description: "Connect as a worker and receive runs with their payloads",
    level: "admin",
  },
  "usage:read": {
    label: "View usage",
    description: "View usage, costs, and budgets",
    level: "read",
  },
  "usage:write": {
    label: "Modify budgets",
    description: "Change budgets and release held runs",
    level: "admin",
  },
  "stats:read": {
    label: "View statistics",
    description: "View usage and performance statistics",
    level: "read",
  },
  "projects:read": {
    label: "View projects",
    description: "View project details and settings",
    level: "read",
  },
  "projects:manage": {
    label: "Manage projects",
    description: "Full project management including settings and deletion",
    level: "admin",
  },
};
