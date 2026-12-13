import type { FailureReason, RunStatus } from "@/hooks/api/types";

/**
 * Compiles only when `Missing` is `never`. Each filter list below is checked
 * against the generated API types, so a state or a reason the server adds, or
 * one the lists name that it removed, fails `bun run typecheck`.
 */
function listsEveryValue<_Missing extends never>(): void {
  // Nothing to run: the check is the type argument.
}

export const EVENT_STATUSES = [
  "waiting",
  "received",
  "timed_out",
  "canceled",
] as const;

// Run status filter options (used by runs, DLQ pages)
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

// Job/Schedule/Workflow enabled/disabled options
export const ENABLED_STATUS_OPTIONS = ["Enabled", "Disabled"] as const;

// Webhook status options
export const WEBHOOK_STATUS_OPTIONS = ["Active", "Inactive"] as const;

// DLQ error type options
export const DLQ_ERROR_TYPES = [
  "job_error",
  "unreachable",
  "crash",
  "system_error",
  "non_retryable",
  "code_changed",
] as const satisfies readonly FailureReason[];
listsEveryValue<Exclude<FailureReason, (typeof DLQ_ERROR_TYPES)[number]>>();

// Run status badge configuration (used by StatusBadge component)
