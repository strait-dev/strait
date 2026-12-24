import type { Run, RunStatus } from "@/hooks/api/types";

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

/**
 * The status to show for a run. The API says "queued" for a job that failed and waits for its next attempt, which a
 * reader could take for one that never started.
 */
export const shownStatus = (
  run: Pick<Run, "attempt" | "started_at" | "status">
): RunStatus | "retrying" =>
  run.status === "queued" && (run.attempt ?? 1) > 1 && !run.started_at
    ? "retrying"
    : run.status;
