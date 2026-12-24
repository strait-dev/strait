import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from "@setluca/ui/components/tooltip";
import { cn } from "@setluca/ui/utils";
import { useNavigate } from "@tanstack/react-router";
import { type KeyboardEvent, type MouseEvent, useRef, useState } from "react";
import type { RunStatus } from "@/hooks/api/types";
import { formatMillis, formatRelativeTime } from "@/lib/format";
import { statusColor, statusTone } from "@/lib/status-color";
import {
  durationScale,
  formatElapsed,
  type HistoryRun,
  isTicking,
  runMillis,
  statusText,
} from "./history";
import { useNow } from "./use-now";

/** The least height, in percent, so that the shortest run is still a bar. */
const LEAST_HEIGHT = 14;
/** A run that did not start has no duration, and gets a stub. */
const STUB_HEIGHT = 22;
const FULL = 100;

/** Cuts a slit near the top of a bar that is longer than the scale. */
const BREAK_MASK =
  "linear-gradient(to bottom, #000 4px, transparent 4px 6px, #000 6px)";

/**
 * The shape of a status, so that color is not the only sign: a failure has a foot, what was stopped is hollow, and what
 * waits has a dark edge.
 */
export function StatusMark({
  status,
  height = FULL,
  broken = false,
}: {
  broken?: boolean;
  height?: number;
  status: RunStatus;
}) {
  const tone = statusTone(status);
  const color = statusColor(status);
  const hollow = tone === "stopped";
  return (
    <span className="flex size-full flex-col gap-0.5">
      <span className="flex min-h-0 flex-1 items-end">
        <span
          className={cn(
            "w-full rounded-[2px]",
            hollow && "border",
            tone === "waiting" && "inset-ring inset-ring-foreground/30",
            tone === "active" && "motion-safe:animate-pulse"
          )}
          style={{
            height: `${height}%`,
            backgroundColor: hollow ? undefined : color,
            borderColor: hollow ? color : undefined,
            maskImage: broken ? BREAK_MASK : undefined,
          }}
        />
      </span>
      <span
        className="h-[3px] w-full shrink-0 rounded-[1px]"
        style={{ backgroundColor: tone === "failure" ? color : undefined }}
      />
    </span>
  );
}

function runTime(run: HistoryRun, now: number): string {
  const millis = runMillis(run, now);
  if (millis === null) {
    return "no duration";
  }
  return isTicking(run) ? formatElapsed(millis) : formatMillis(millis);
}

type RunMarksProps = {
  className?: string;
  /** What the marks are of, for a screen reader. */
  label: string;
  markClassName?: string;
  /** Newest first, as the API gives them. */
  runs: HistoryRun[];
  /** The duration that fills a mark. Without one the runs set it themselves. */
  scale?: number;
};

/**
 * One mark a run, the newest on the right. The height is how long it took. A mark opens its run. All marks together are
 * one stop of the Tab key, and the arrow keys move between them.
 */
export function RunMarks({
  className,
  label,
  markClassName,
  runs,
  scale,
}: RunMarksProps) {
  const navigate = useNavigate();
  const box = useRef<HTMLFieldSetElement>(null);
  const now = useNow(runs.some(isTicking));
  const [shown, setShown] = useState<{ id: string; left: number } | null>(null);
  const oldestFirst = [...runs].reverse();
  const full =
    scale ?? durationScale(runs.map((run) => runMillis(run, now) ?? 0));
  const shownRun = shown ? runs.find(({ id }) => id === shown.id) : undefined;
  // The mark that the Tab key reaches: the last one that had the focus, or the newest.
  const stop = shownRun?.id ?? runs[0]?.id;

  const show = (mark: HTMLElement, id: string) =>
    setShown({ id, left: mark.offsetLeft + mark.offsetWidth / 2 });

  const open = (event: MouseEvent, id: string) => {
    // The row of a table opens something else.
    event.stopPropagation();
    const newTab = event.metaKey || event.ctrlKey || event.shiftKey;
    if (!newTab) {
      event.preventDefault();
      navigate({ to: "/app/runs/$id", params: { id } });
    }
  };

  const move = (event: KeyboardEvent<HTMLElement>) => {
    const marks = [
      ...(box.current?.querySelectorAll<HTMLElement>("a") ?? []),
    ].filter((mark) => mark.offsetWidth > 0);
    const at = marks.indexOf(event.currentTarget);
    const next = {
      ArrowLeft: marks[at - 1],
      ArrowRight: marks[at + 1],
      Home: marks[0],
      End: marks.at(-1),
    }[event.key];
    if (next) {
      event.preventDefault();
      next.focus();
    }
  };

  return (
    <fieldset
      aria-label={label}
      className="min-w-0"
      onPointerLeave={() => setShown(null)}
      ref={box}
    >
      {/* Not on the fieldset: in a flex column its children would not get its height. */}
      <div className={cn("relative flex", className)}>
        {oldestFirst.map((run) => {
          const millis = runMillis(run, now);
          const height =
            millis === null || full === 0
              ? STUB_HEIGHT
              : Math.min(Math.max((millis / full) * FULL, LEAST_HEIGHT), FULL);
          return (
            <a
              aria-label={`${statusText(run.status)}, ${runTime(run, now)}, ${formatRelativeTime(run.created_at)}`}
              className={cn(
                "h-full rounded-[3px] px-px opacity-100 starting:opacity-0 transition-opacity duration-(--duration-base) ease-(--ease-out) hover:bg-foreground/10 focus-visible:bg-foreground/10 focus-visible:outline-focus",
                markClassName
              )}
              data-run-mark={run.id}
              href={`/app/runs/${run.id}`}
              key={run.id}
              onBlur={() => setShown(null)}
              onClick={(event) => open(event, run.id)}
              onFocus={(event) => show(event.currentTarget, run.id)}
              onKeyDown={move}
              onPointerEnter={(event) => show(event.currentTarget, run.id)}
              suppressHydrationWarning
              tabIndex={run.id === stop ? 0 : -1}
            >
              <StatusMark
                broken={millis !== null && millis > full}
                height={height}
                status={run.status}
              />
            </a>
          );
        })}
        {shown && shownRun ? (
          <Tooltip open>
            <TooltipTrigger
              render={
                <span
                  aria-hidden="true"
                  className="pointer-events-none absolute inset-y-0 w-px"
                  style={{ left: shown.left }}
                  tabIndex={-1}
                />
              }
            />
            <TooltipContent className="pointer-events-none">
              <MarkDetails now={now} run={shownRun} />
            </TooltipContent>
          </Tooltip>
        ) : null}
      </div>
    </fieldset>
  );
}

function MarkDetails({ now, run }: { now: number; run: HistoryRun }) {
  return (
    <span className="flex max-w-64 flex-col gap-0.5">
      <span className="flex items-center gap-1.5 font-medium">
        <span
          aria-hidden="true"
          className="size-2 shrink-0 rounded-[2px]"
          style={{ backgroundColor: statusColor(run.status) }}
        />
        {statusText(run.status)}
        <span className="tabular-nums">{runTime(run, now)}</span>
      </span>
      <span className="opacity-70">{formatRelativeTime(run.created_at)}</span>
      {run.error ? (
        <span className="line-clamp-2 break-words opacity-70">{run.error}</span>
      ) : null}
    </span>
  );
}
