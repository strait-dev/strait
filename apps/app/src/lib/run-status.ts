import type { RunStatus } from "@/hooks/api/types";

const FAILED: ReadonlySet<RunStatus> = new Set([
  "failed",
  "timed_out",
  "dead_letter",
]);

const ENDED: ReadonlySet<RunStatus> = new Set([
  ...FAILED,
  "completed",
  "expired",
  "canceled",
]);

/** Whether the run did not do its work, so its error is worth a look. */
export const runFailed = (status: RunStatus): boolean => FAILED.has(status);

/** Whether the run is over. Only then can it be replayed, and no longer canceled. */
export const runEnded = (status: RunStatus): boolean => ENDED.has(status);
