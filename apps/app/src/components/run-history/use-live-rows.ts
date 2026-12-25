import {
  type PointerEvent,
  type RefObject,
  useEffect,
  useRef,
  useState,
} from "react";
import type { RunStatus } from "@/hooks/api/types";
import { changedRunIds, type HistoryRun } from "./history";

const HIGHLIGHT_MS = 1600;

type Look = {
  newest: number;
  scope: string;
  statuses: ReadonlyMap<string, RunStatus>;
};

const lookAt = (runs: HistoryRun[], scope: string): Look => ({
  newest: Math.max(0, ...runs.map((run) => Date.parse(run.created_at))),
  scope,
  statuses: new Map(runs.map(({ id, status }) => [id, status])),
});

/** Tints a row and lets the tint go. Nothing moves, so it also suits reduced motion. */
function highlight(row: Element | null | undefined) {
  row?.animate?.(
    [
      {
        backgroundColor:
          "color-mix(in oklab, var(--foreground) 10%, transparent)",
      },
      { backgroundColor: "transparent" },
    ],
    { duration: HIGHLIGHT_MS, easing: "ease-out" }
  );
}

/**
 * Points out the rows of runs that came or changed while the person looks at the table. `scope` is what the table
 * shows, as its filters and its page: rows that change because of that are not news.
 */
export function useRowHighlights(
  table: RefObject<HTMLElement | null>,
  runs: HistoryRun[] | undefined,
  scope: string
) {
  const last = useRef<Look | undefined>(undefined);
  useEffect(() => {
    if (!runs) {
      return;
    }
    const before = last.current;
    last.current = lookAt(runs, scope);
    if (before?.scope !== scope) {
      return;
    }
    const newest = before.statuses.size > 0 ? before.newest : 0;
    for (const id of changedRunIds(before.statuses, newest, runs)) {
      highlight(
        table.current
          ?.querySelector(`[data-run-row="${CSS.escape(id)}"]`)
          ?.closest("tr")
      );
    }
  }, [runs, scope, table]);
}

/** The rows as they stood, each with its latest state. A row that has left the page stays as it was. */
export function holdRows<Row extends { id: string }>(
  held: Row[],
  latest: Row[]
): { rows: Row[]; waiting: number } {
  const byId = new Map(latest.map((row) => [row.id, row]));
  const heldIds = new Set(held.map(({ id }) => id));
  return {
    rows: held.map((row) => byId.get(row.id) ?? row),
    waiting: latest.filter(({ id }) => !heldIds.has(id)).length,
  };
}

/**
 * Keeps the rows in place while the mouse is over the table, so that a new run never moves the row under the pointer.
 * The new ones wait until the mouse leaves or the person asks for them.
 */
export function useSteadyRows<Row extends { id: string }>(
  latest: Row[],
  scope: string
) {
  const [held, setHeld] = useState<{ rows: Row[]; scope: string } | null>(null);
  const steady =
    held?.scope === scope
      ? holdRows(held.rows, latest)
      : { rows: latest, waiting: 0 };
  return {
    ...steady,
    release: () => setHeld(null),
    holders: {
      // Not on enter: the mouse may already be there when the page starts to listen.
      onPointerMove: (event: PointerEvent) => {
        if (
          event.pointerType === "mouse" &&
          held?.scope !== scope &&
          latest.length > 0
        ) {
          setHeld({ rows: latest, scope });
        }
      },
      onPointerLeave: () => setHeld(null),
    },
  };
}
