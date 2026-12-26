import type { FailureReason, RunKind, RunStatus } from "@/hooks/api/types";

/**
 * Compiles only when `Missing` is `never`. Each filter list below is checked
 * against the generated API types, so a status or a reason the server adds, or
 * one the lists name that it removed, fails `bun run typecheck`.
 */
function listsEveryValue<_Missing extends never>(): void {
  // Nothing to run: the check is the type argument.
}

// Where a wait is (used by the waits page)
export const WAIT_STATUSES = [
  "waiting",
  "received",
  "timed_out",
  "canceled",
] as const;

// Run status filter options (used by the runs page)
export const RUN_STATUS_OPTIONS = [
  "scheduled",
  "queued",
  "running",
  "waiting",
  "paused",
  "completed",
  "failed",
  "timed_out",
  "expired",
  "canceled",
  "dead_letter",
] as const satisfies readonly RunStatus[];
listsEveryValue<Exclude<RunStatus, (typeof RUN_STATUS_OPTIONS)[number]>>();

/** What a run can be a run of, with how the pages name it. */
export const RUN_KIND_LABELS = {
  job: "Job",
  pipeline: "Pipeline",
  workflow: "Workflow",
} as const satisfies Record<RunKind, string>;

const TRIGGER_LABELS = new Map([
  ["manual", "API or dashboard"],
  ["cron", "Schedule"],
  ["event", "Event"],
  ["spawn", "Another run"],
  ["pipeline", "Pipeline"],
  ["retry", "Retry"],
  ["debounce", "Debounce"],
  ["replay", "Replay"],
]);

/** What started a run, in words. */
export const triggerLabel = (trigger: string): string =>
  TRIGGER_LABELS.get(trigger) ?? (trigger || "Not known");

export const RUN_KINDS = Object.keys(RUN_KIND_LABELS) as RunKind[];

// Job/Schedule/Pipeline enabled/disabled options
export const ENABLED_STATUS_OPTIONS = ["Enabled", "Disabled"] as const;

// Webhook status options
export const WEBHOOK_STATUS_OPTIONS = ["Active", "Inactive"] as const;

// Why a run became a dead letter (used by the dead letters page)
export const DLQ_ERROR_TYPES = [
  "job_error",
  "unreachable",
  "crash",
  "system_error",
  "non_retryable",
  "code_changed",
] as const satisfies readonly FailureReason[];
listsEveryValue<Exclude<FailureReason, (typeof DLQ_ERROR_TYPES)[number]>>();

/** Why a run failed, in words. The error of the run says the details. */
export const FAILURE_REASON_LABELS = {
  job_error: "The run returned an error",
  unreachable: "The endpoint could not be reached",
  crash: "The run crashed",
  system_error: "Strait could not finish the run",
  non_retryable: "The run failed and was not retried",
  code_changed: "The code changed while the run was waiting",
} as const satisfies Record<FailureReason, string>;
