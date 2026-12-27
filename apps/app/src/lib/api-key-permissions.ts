/**
 * The permissions that a person can give an API key here, by the names of the
 * v2 API. A key needs the trigger of a kind to start its runs, also through a
 * schedule or an event trigger.
 */
export const API_KEY_PERMISSIONS = [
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
  "schedules:read",
  "schedules:write",
  "events:read",
  "events:write",
  "events:send",
  "deployments:read",
  "deployments:write",
  "secrets:write",
  "webhooks:read",
  "webhooks:write",
  "workers:connect",
  "api-keys:manage",
] as const;
