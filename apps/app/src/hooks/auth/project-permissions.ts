/**
 * What the signed-in person may do in the project, from the permissions that
 * GET /v2/me gives. It only decides what a page offers: the API checks each
 * call again.
 *
 * Kept free of server/React imports so it can be unit tested directly; the
 * React Query hook lives in use-project-permissions.ts.
 */

const PERMISSION_ALL = "*";

/** The permission each flag stands for, by the names of the v2 API. */
const FLAG_PERMISSIONS = {
  canWriteJobs: "jobs:write",
  canTriggerJobs: "jobs:trigger",
  canWritePipelines: "pipelines:write",
  canTriggerPipelines: "pipelines:trigger",
  canWriteWorkflows: "workflows:write",
  canTriggerWorkflows: "workflows:trigger",
  canWriteRuns: "runs:write",
  canReplayDeadLetters: "dead-letters:replay",
  canPurgeDeadLetters: "dead-letters:purge",
  canWriteSchedules: "schedules:write",
  canWriteEvents: "events:write",
  canSendEvents: "events:send",
  canWriteWebhooks: "webhooks:write",
  canWriteLogDrains: "log-drains:write",
  canManageApiKeys: "api-keys:manage",
  canWriteDeployments: "deployments:write",
  canManageProject: "projects:manage",
  canReadUsage: "usage:read",
  canReadWorkers: "workers:read",
  canWriteWorkers: "workers:write",
  canReadEnvironments: "environments:read",
  canWriteEnvironments: "environments:write",
  canReadSecrets: "secrets:read",
  canWriteSecrets: "secrets:write",
  canReadNotifications: "notifications:read",
  canWriteNotifications: "notifications:write",
  canReadAudit: "audit:read",
} as const;

type PermissionFlag = keyof typeof FLAG_PERMISSIONS;

export type ProjectPermissionFlags = { permissions: string[] } & Record<
  PermissionFlag,
  boolean
>;

/** A permission is granted when present explicitly or via the "*" wildcard. */
export function hasPermission(permissions: string[], permission: string) {
  return (
    permissions.includes(PERMISSION_ALL) || permissions.includes(permission)
  );
}

/** A write permission does not carry the trigger: the API asks for each. */
export function flagsFromPermissions(
  permissions: string[]
): ProjectPermissionFlags {
  const flags = Object.entries(FLAG_PERMISSIONS).map(([flag, permission]) => [
    flag,
    hasPermission(permissions, permission),
  ]);
  return {
    permissions,
    ...(Object.fromEntries(flags) as Record<PermissionFlag, boolean>),
  };
}

export const emptyProjectPermissionFlags: ProjectPermissionFlags =
  flagsFromPermissions([]);
