import type { RunStatus, RunSummary } from "@/hooks/api/types";
import { capitalize, formatMillis } from "@/lib/format";
import { runEnded, runFailed } from "@/lib/run-status";

/** The part of a run that a mark draws. */
export type HistoryRun = Pick<
  RunSummary,
  "id" | "status" | "created_at" | "started_at" | "finished_at" | "error"
>;

const SECOND = 1000;
const MINUTE = 60 * SECOND;

/** How long a run took, or has taken so far. Null for a run that has not started. */
export function runMillis(run: HistoryRun, now: number): number | null {
  if (!run.started_at) {
    return null;
  }
  if (!run.finished_at && runEnded(run.status)) {
    return null;
  }
  const end = run.finished_at ? Date.parse(run.finished_at) : now;
  const millis = end - Date.parse(run.started_at);
  return Number.isFinite(millis) ? Math.max(millis, 0) : null;
}

/** Whether the time of a run still grows. */
export const isTicking = (run: HistoryRun): boolean =>
  run.status === "running" && !!run.started_at;

/** A time that grows, in whole seconds so that it does not flicker. */
export const formatElapsed = (millis: number): string =>
  millis < MINUTE
    ? `${Math.floor(millis / SECOND)}s`
    : formatMillis(Math.floor(millis / SECOND) * SECOND);

export const statusText = (status: RunStatus): string =>
  capitalize(status.replaceAll("_", " "));

/** The runs of each owner, in the order they came. */
export function groupRuns<Run extends HistoryRun & { owner: string }>(
  runs: Run[]
): Map<string, Run[]> {
  const groups = new Map<string, Run[]>();
  for (const run of runs) {
    const group = groups.get(run.owner);
    if (group) {
      group.push(run);
    } else {
      groups.set(run.owner, [run]);
    }
  }
  return groups;
}

export type RunNumbers = {
  /** How many runs each status has, the most common first. */
  counts: [RunStatus, number][];
  failed: number;
  /** How many of the newest judged runs failed one after the other. */
  failuresInARow: number;
  lastFailure: HistoryRun | undefined;
  longestMs: number | null;
  medianMs: number | null;
  succeeded: number;
  /** Of the runs that succeeded or failed. A canceled run says nothing about the code. */
  successRate: number | null;
};

/** What the runs say together. They come newest first. */
export function runNumbers(runs: HistoryRun[]): RunNumbers {
  const counts = new Map<RunStatus, number>();
  for (const { status } of runs) {
    counts.set(status, (counts.get(status) ?? 0) + 1);
  }
  const judged = runs.filter(
    ({ status }) => status === "completed" || runFailed(status)
  );
  const succeeded = counts.get("completed") ?? 0;
  const lastSuccess = judged.findIndex(({ status }) => status === "completed");
  const durations = judged
    .map((run) => runMillis(run, 0))
    .filter((millis) => millis !== null)
    .sort((a, b) => a - b);
  return {
    counts: [...counts].sort(([, a], [, b]) => b - a),
    failed: judged.length - succeeded,
    failuresInARow: lastSuccess === -1 ? judged.length : lastSuccess,
    lastFailure: judged.find(({ status }) => runFailed(status)),
    longestMs: durations.at(-1) ?? null,
    medianMs: median(durations),
    succeeded,
    successRate: judged.length > 0 ? (succeeded / judged.length) * 100 : null,
  };
}

function median(sorted: number[]): number | null {
  if (sorted.length === 0) {
    return null;
  }
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1
    ? sorted[middle]
    : (sorted[middle - 1] + sorted[middle]) / 2;
}

/** A rate for the reader. It says 100% only when nothing failed, and 0% only when nothing worked. */
export function formatRate(rate: number): string {
  if (rate > 99 && rate < 100) {
    return "99%";
  }
  return rate > 0 && rate < 1 ? "1%" : `${Math.round(rate)}%`;
}

const FEW_DURATIONS = 5;
const MOST_OF_THEM = 0.8;
const OUTLIER_TIMES = 4;
const ROOM_ABOVE = 1.5;

/**
 * The duration that fills a bar. One run that is far longer than the rest would press all others flat, so
 * the scale then ends above most of them and the longer bars are drawn with a break.
 */
export function durationScale(durations: number[]): number {
  const sorted = durations.filter((millis) => millis > 0).sort((a, b) => a - b);
  const longest = sorted.at(-1) ?? 0;
  if (sorted.length < FEW_DURATIONS) {
    return longest;
  }
  const most = sorted[Math.ceil(sorted.length * MOST_OF_THEM) - 1];
  return longest > most * OUTLIER_TIMES ? most * ROOM_ABOVE : longest;
}

/**
 * The runs that came or changed their status since the last look. An older run that moves onto the page, as when
 * another one leaves it, is not news.
 */
export function changedRunIds(
  before: ReadonlyMap<string, RunStatus>,
  newestBefore: number,
  runs: HistoryRun[]
): string[] {
  return runs
    .filter(({ id, status, created_at }) =>
      before.has(id)
        ? before.get(id) !== status
        : Date.parse(created_at) > newestBefore
    )
    .map(({ id }) => id);
}
