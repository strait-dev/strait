/**
 * What the API key of a CLI sign-in may do: `CLIDefaultPermissions` in
 * apps/strait/internal/domain/permissions.go. The API sets them, and the page
 * that approves the sign-in shows them. A test reads that file and fails when
 * the two differ.
 */
export const CLI_KEY_PERMISSIONS: string[] = [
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
  "workers:read",
  "workers:write",
  "usage:read",
  "stats:read",
  "projects:read",
];

/** `defaultCLIKeyLifetimeDays` of the API. The project can set a shorter one. */
export const CLI_KEY_LIFETIME_DAYS = 90;
