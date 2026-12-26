/** What the axis needs to know of a step, an attempt or a wait. */
type Timed = {
  status?: string;
  started_at?: string | null;
  finished_at?: string | null;
};

/** Where the bar of a step sits on the time axis of its run, in percent. */
export type StepBar = { left: number; width: number };

export type StepTimeline<Step extends Timed> = {
  /** The steps, in the order they started. Those that have not started come last. */
  rows: { step: Step; bar: StepBar | null }[];
  /** How long the axis is. */
  totalMs: number;
};

const STEP_ENDED = new Set([
  "canceled",
  "completed",
  "dead_letter",
  "expired",
  "failed",
  "skipped",
  "timed_out",
]);

/** Whether nothing more happens to the step. */
export const stepEnded = (step: Timed) =>
  Boolean(step.finished_at) || STEP_ENDED.has(step.status ?? "");

const millis = (at: string | null | undefined) =>
  at ? new Date(at).getTime() : undefined;

const known = (value: number | undefined): value is number =>
  value !== undefined;

/**
 * Places the steps of a run on one time axis. It starts with the run and ends with it, or now for a run that goes on.
 * Leave `now` out where the clock may not be read, as on the server: the axis then ends at the last time that is known.
 */
export function stepTimeline<Step extends Timed>(
  steps: readonly Step[],
  run: { started_at?: string | null; finished_at?: string | null },
  now?: number
): StepTimeline<Step> {
  const times = steps.map((step) => ({
    step,
    start: millis(step.started_at),
    end: millis(step.finished_at),
  }));
  const starts = [millis(run.started_at), ...times.map(({ start }) => start)];
  const axisStart = Math.min(...starts.filter(known));
  const runEnd = millis(run.finished_at);
  const ends = [
    runEnd,
    runEnd === undefined ? now : undefined,
    ...times.flatMap(({ start, end }) => [start, end]),
  ];
  const axisEnd = Math.max(...ends.filter(known));
  const totalMs = Number.isFinite(axisEnd - axisStart)
    ? Math.max(axisEnd - axisStart, 0)
    : 0;
  const percent = (ms: number) => (totalMs === 0 ? 0 : (ms / totalMs) * 100);

  // `times` is new here, so it can be sorted in place.
  const rows = times
    .sort(
      (a, b) =>
        (a.start ?? Number.POSITIVE_INFINITY) -
          (b.start ?? Number.POSITIVE_INFINITY) || 0
    )
    .map(({ step, start, end }) => {
      if (start === undefined) {
        return { step, bar: null };
      }
      // A step that ended at a time nobody saved is a mark where it started.
      const until = end ?? (stepEnded(step) ? start : axisEnd);
      return {
        step,
        bar: {
          left: percent(start - axisStart),
          width: percent(Math.max(until - start, 0)),
        },
      };
    });
  return { rows, totalMs };
}
