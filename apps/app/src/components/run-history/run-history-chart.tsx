import { formatMillis, formatRelativeTime } from "@/lib/format";
import {
  durationScale,
  type HistoryRun,
  runMillis,
  runNumbers,
  statusText,
} from "./history";
import { RunMarks, StatusMark } from "./run-marks";

const SHOWN_RUNS = 60;
const FULL = 100;

/** The last runs of one thing: how each ended and how long it took. */
export function RunHistoryChart({ runs }: { runs: HistoryRun[] }) {
  const shown = runs.slice(0, SHOWN_RUNS);
  const scale = durationScale(shown.map((run) => runMillis(run, 0) ?? 0));
  const { counts, medianMs } = runNumbers(shown);
  const medianAt =
    medianMs !== null && scale > 0 ? (medianMs / scale) * FULL : null;
  const span = [shown.at(-1), shown.at(0)]
    .map((run) => (run ? formatRelativeTime(run.created_at) : ""))
    .filter((time, at, times) => times.indexOf(time) === at)
    .join(" to ");
  return (
    <figure className="flex flex-col gap-2 pt-2">
      <div className="relative">
        <div
          aria-hidden="true"
          className="pointer-events-none absolute inset-x-0 top-0 bottom-[5px] border-b text-muted-foreground text-xs tabular-nums"
        >
          {scale > 0 ? (
            <span className="absolute inset-x-0 top-0 flex -translate-y-1/2 items-center gap-2">
              <span className="w-12 shrink-0">{formatMillis(scale)}</span>
              <span className="h-px flex-1 bg-border" />
            </span>
          ) : null}
          {medianAt === null ? null : (
            <span
              className="absolute inset-x-0 flex translate-y-1/2 items-center gap-2"
              style={{ bottom: `${medianAt}%` }}
            >
              {/* Too close to the top line, the two labels would sit on each other. */}
              <span className="w-12 shrink-0">
                {medianAt < 85 ? formatMillis(medianMs ?? 0) : ""}
              </span>
              <span className="flex-1 border-muted-foreground/50 border-t border-dashed" />
            </span>
          )}
        </div>
        <RunMarks
          className="ml-14 h-36"
          label={`Last ${shown.length} runs`}
          markClassName="min-w-1.5 max-w-6 flex-1 px-px max-sm:nth-last-[n+37]:hidden"
          runs={shown}
          scale={scale}
        />
      </div>
      <figcaption className="flex flex-wrap items-center gap-x-4 gap-y-1 pl-14 text-muted-foreground text-xs">
        {counts.map(([status, count]) => (
          <span className="flex items-center gap-1.5" key={status}>
            <span aria-hidden="true" className="h-3.5 w-1.5">
              <StatusMark status={status} />
            </span>
            {statusText(status)}
            <span className="text-foreground tabular-nums">{count}</span>
          </span>
        ))}
        {medianAt === null ? null : (
          <span className="flex items-center gap-1.5">
            <span
              aria-hidden="true"
              className="w-3 border-muted-foreground/50 border-t border-dashed"
            />
            Median duration
          </span>
        )}
        <span className="ml-auto" suppressHydrationWarning>
          {span}
        </span>
      </figcaption>
    </figure>
  );
}
