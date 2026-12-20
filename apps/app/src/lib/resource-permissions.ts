import type { RunKind, RunSummary, Schedule } from "@/hooks/api/types";
import type { ProjectPermissionFlags } from "@/hooks/auth/use-project-permissions";
import { RUN_KINDS } from "@/lib/status";

export function jobResourcePermissions(permissions: ProjectPermissionFlags) {
  return {
    canCreate: permissions.canWriteJobs,
    canEdit: permissions.canWriteJobs,
    canDelete: permissions.canWriteJobs,
    canPauseResume: permissions.canWriteJobs,
    canTrigger: permissions.canTriggerJobs,
  };
}

export function pipelineResourcePermissions(
  permissions: ProjectPermissionFlags
) {
  return {
    canCreate: permissions.canWritePipelines,
    canDelete: permissions.canWritePipelines,
    canPauseResume: permissions.canWritePipelines,
    canTrigger: permissions.canTriggerPipelines,
  };
}

const CAN_TRIGGER = {
  job: "canTriggerJobs",
  pipeline: "canTriggerPipelines",
  workflow: "canTriggerWorkflows",
} as const satisfies Record<RunKind, keyof ProjectPermissionFlags>;

/** The kinds that the person may start, so may also point a trigger at. */
export function triggerableKinds(
  permissions: ProjectPermissionFlags
): RunKind[] {
  return RUN_KINDS.filter((kind) => permissions[CAN_TRIGGER[kind]]);
}

/**
 * A schedule starts runs, so making, changing or resuming one also takes the
 * trigger of its target. Pausing or deleting one starts nothing.
 */
export function scheduleResourcePermissions(
  permissions: ProjectPermissionFlags
) {
  const kinds = permissions.canWriteSchedules
    ? triggerableKinds(permissions)
    : [];
  return {
    /** The kinds of target the person may schedule. */
    kinds,
    canCreate: kinds.length > 0,
    canStop: permissions.canWriteSchedules,
    canStart: (schedule: Pick<Schedule, "target">) =>
      kinds.includes(schedule.target.kind),
  };
}

/**
 * A replay starts a run, so the trigger of the kind is enough for it. For a
 * dead letter the permission to replay dead letters is enough too.
 */
export function canReplayRun(
  permissions: ProjectPermissionFlags,
  run: Pick<RunSummary, "kind" | "status">
): boolean {
  return (
    permissions.canWriteRuns ||
    permissions[CAN_TRIGGER[run.kind]] ||
    (run.status === "dead_letter" && permissions.canReplayDeadLetters)
  );
}

export function dlqResourcePermissions(permissions: ProjectPermissionFlags) {
  return {
    canPurge: permissions.canPurgeDeadLetters,
    /** Many at once asks for more than one by one does. */
    canReplayMany: permissions.canWriteRuns,
  };
}

export function webhookResourcePermissions(
  permissions: ProjectPermissionFlags
) {
  return {
    canCreate: permissions.canWriteWebhooks,
    canDelete: permissions.canWriteWebhooks,
  };
}
