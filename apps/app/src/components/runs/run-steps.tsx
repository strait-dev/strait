import { cn } from "@setluca/ui/utils";
import { useEffect, useRef } from "react";
import { RelativeTime } from "@/components/common/relative-time";
import { Took, useNow } from "@/components/run-graph/elapsed";
import { type GraphNode, isOpen } from "@/components/run-graph/model";
import { StatusGlyph } from "@/components/run-graph/status-glyph";
import { isSleep, statusText } from "@/components/run-graph/words";
import type { Run } from "@/hooks/api/types";
import { formatMillis } from "@/lib/format";
import { runEnded } from "@/lib/run-status";
import { statusColor } from "@/lib/status-color";
import { type StepBar, stepTimeline } from "@/lib/step-timeline";

/** The kinds that only pass time. Their bars are striped, so that work stands out. */
const WAITS = new Set([
  "queue",
  "sleep",
  "sleep_until",
  "wait_for_event",
  "select",
  "approval",
]);

/** The kinds that are moments of the run and take no time of their own. */
const MOMENTS = new Set(["trigger", "result", "between_steps"]);

/** The nodes of a graph that have a row in the timeline. */
export const timelineNodes = (nodes: GraphNode[]) =>
  nodes.filter(({ kind }) => !MOMENTS.has(kind));

/** What a reader has to know of a step besides its status. */
function StepNotes({ node }: { node: GraphNode }) {
  return (
    <>
      {node.step && node.attempt !== undefined && node.attempt > 1 ? (
        <span>try {node.attempt}</span>
      ) : null}
      {node.nextTryAt ? (
        <span>
          next try <RelativeTime focusable={false} value={node.nextTryAt} />
        </span>
      ) : null}
      {node.waitUntil ? (
        <span>
          {isSleep(node) ? "wakes" : "times out"}{" "}
          <RelativeTime focusable={false} value={node.waitUntil} />
        </span>
      ) : null}
      {node.timedOut ? <span>timed out</span> : null}
      {node.branch ? <span>in {node.branch}</span> : null}
    </>
  );
}

function Bar({ bar, node }: { bar: StepBar | null; node: GraphNode }) {
  const color = statusColor(node.status ?? "");
  const striped = WAITS.has(node.kind) || node.status === "retrying";
  return (
    <span
      aria-hidden="true"
      className="relative col-span-2 block h-2 w-full overflow-hidden rounded-full bg-foreground/8 md:col-span-1"
    >
      {bar ? (
        <span
          className="absolute inset-y-0 min-w-1 rounded-full"
          data-testid="step-bar"
          style={{
            // Kept inside the track, also for a step of no length at the end.
            left: `min(${bar.left}%, calc(100% - 0.25rem))`,
            width: `${bar.width}%`,
            background: striped
              ? `repeating-linear-gradient(135deg, ${color} 0 3px, color-mix(in oklab, ${color} 35%, transparent) 3px 6px)`
              : color,
          }}
        />
      ) : null}
    </span>
  );
}

const ROW_GRID =
  "grid grid-cols-[minmax(0,1fr)_auto] items-center gap-x-4 gap-y-1.5 px-4 md:grid-cols-[minmax(0,2fr)_minmax(0,3fr)_4.5rem]";

type RunStepsProps = {
  run: Pick<Run, "status" | "started_at" | "finished_at" | "retrying_since">;
  nodes: GraphNode[];
  selectedId?: string;
  onSelect: (id: string) => void;
  /** Whether the run has more steps than `nodes`. */
  hasMore?: boolean;
};

/** When each part of a run ran, in the order they started. It says in words all that the graph shows. */
export function RunSteps({
  run,
  nodes,
  selectedId,
  onSelect,
  hasMore = false,
}: RunStepsProps) {
  const now = useNow(!runEnded(run.status) && nodes.some(isOpen));
  // A job that waits for its next attempt has no start for it. The wait began with the first failure.
  const timed = nodes.map((node) =>
    node.status === "retrying" && !node.started_at
      ? { ...node, started_at: run.retrying_since }
      : node
  );
  const { rows, totalMs } = stepTimeline(timed, run, now);
  const list = useRef<HTMLOListElement>(null);

  // Shows the selected row inside the list, without moving the page.
  useEffect(() => {
    const box = list.current;
    const row = selectedId
      ? box?.querySelector<HTMLElement>(
          `[data-row="${CSS.escape(selectedId)}"]`
        )
      : null;
    if (!(box && row)) {
      return;
    }
    const top = row.offsetTop;
    if (top < box.scrollTop) {
      box.scrollTop = top;
    } else if (top + row.offsetHeight > box.scrollTop + box.clientHeight) {
      box.scrollTop = top + row.offsetHeight - box.clientHeight;
    }
  }, [selectedId]);

  return (
    <section aria-label="Timeline" className="flex min-w-0 flex-col">
      <div
        className={cn(
          ROW_GRID,
          "border-b py-2.5 text-muted-foreground text-xs"
        )}
      >
        <h2 className="font-medium text-foreground text-sm">Timeline</h2>
        <span
          aria-hidden="true"
          className="hidden justify-between tabular-nums md:flex"
        >
          <span>0</span>
          <span>{formatMillis(totalMs / 2)}</span>
          <span>{formatMillis(totalMs)}</span>
        </span>
      </div>
      {rows.length === 0 ? (
        <p className="p-4 text-muted-foreground text-sm">
          No step of this run has started yet.
        </p>
      ) : (
        <ol
          className="relative max-h-[28rem] divide-y overflow-y-auto overscroll-contain"
          ref={list}
        >
          {rows.map(({ step: node, bar }) => (
            <li data-row={node.id} key={node.id}>
              <button
                aria-pressed={node.id === selectedId}
                className={cn(
                  ROW_GRID,
                  "w-full cursor-pointer py-2.5 text-start outline-none hover:bg-muted/50 focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-inset",
                  node.id === selectedId && "bg-muted hover:bg-muted"
                )}
                onClick={() => onSelect(node.id)}
                type="button"
              >
                <span className="flex min-w-0 items-start gap-2">
                  <span className="mt-0.5 flex">
                    <StatusGlyph
                      reached={node.reached || isOpen(node)}
                      status={node.status ?? ""}
                    />
                  </span>
                  <span className="flex min-w-0 flex-col gap-0.5">
                    <span
                      className={cn(
                        "truncate text-sm",
                        node.step && "font-mono text-xs leading-5"
                      )}
                      title={node.label}
                    >
                      {node.label}
                    </span>
                    <span className="flex flex-wrap gap-x-2 text-muted-foreground text-xs">
                      <span>{statusText(node)}</span>
                      <StepNotes node={node} />
                    </span>
                  </span>
                </span>
                <span className="text-end text-muted-foreground text-xs tabular-nums md:order-last">
                  <Took node={node} />
                </span>
                <Bar bar={bar} node={node} />
              </button>
            </li>
          ))}
        </ol>
      )}
      {hasMore ? (
        <p className="border-t p-4 text-muted-foreground text-sm">
          This run has more steps than the {nodes.length} shown here.
        </p>
      ) : null}
    </section>
  );
}
