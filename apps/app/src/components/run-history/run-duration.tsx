import { createContext, type ReactNode, use } from "react";
import { formatMillis } from "@/lib/format";
import { statusColor } from "@/lib/status-color";
import {
  durationScale,
  formatElapsed,
  type HistoryRun,
  isTicking,
  runMillis,
} from "./history";
import { useNow } from "./use-now";

const ScaleContext = createContext(0);

/** Gives the durations inside it one scale, so that the eye can compare the rows of a table. */
export function DurationScale({
  children,
  runs,
}: {
  children: ReactNode;
  runs: HistoryRun[];
}) {
  // A run that still runs is left out: the scale would move with each tick.
  const scale = durationScale(
    runs.map((run) => (isTicking(run) ? 0 : (runMillis(run, 0) ?? 0)))
  );
  return <ScaleContext value={scale}>{children}</ScaleContext>;
}

/** Short enough to read as short, long enough to see. */
const LEAST_PART = 0.02;

/** How long a run took, as a number and as a bar. It ticks while the run runs. */
export function RunDuration({
  bar = true,
  run,
}: {
  /** Off in a table that has no room to compare the rows. */
  bar?: boolean;
  run: HistoryRun;
}) {
  const scale = use(ScaleContext);
  const ticking = isTicking(run);
  const millis = runMillis(run, useNow(ticking));
  if (millis === null) {
    return (
      <span className="text-muted-foreground" data-run-row={run.id}>
        -
      </span>
    );
  }
  const text = ticking ? formatElapsed(millis) : formatMillis(millis);
  if (!bar) {
    return (
      // The time so far of a run that goes on is not the same on the server and in the browser.
      <span className="tabular-nums" suppressHydrationWarning>
        {text}
      </span>
    );
  }
  const part = scale > 0 ? millis / scale : 1;
  const isOver = part > 1;
  return (
    <span
      className="flex items-center gap-2 whitespace-nowrap tabular-nums"
      data-run-row={run.id}
    >
      <span
        aria-hidden="true"
        className="flex @max-md/run-rows:hidden h-1.5 w-16 shrink-0 gap-px overflow-hidden rounded-full bg-chart-track"
      >
        <span
          className="h-full flex-1 origin-left rounded-full"
          style={{
            backgroundColor: statusColor(run.status),
            transform: `scaleX(${Math.min(Math.max(part, LEAST_PART), 1)})`,
          }}
        />
        {isOver ? (
          // The gap says that the bar goes on past the scale.
          <span
            className="h-full w-1 shrink-0"
            style={{ backgroundColor: statusColor(run.status) }}
          />
        ) : null}
      </span>
      <span className="min-w-12">{text}</span>
    </span>
  );
}
