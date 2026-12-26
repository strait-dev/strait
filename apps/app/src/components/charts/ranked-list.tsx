import { cn } from "@setluca/ui/utils";
import type { ReactNode } from "react";

type RankedRow = {
  color?: string;
  key: string;
  /** What the row is, as text or as a link. */
  label: ReactNode;
  note?: ReactNode;
  opacity?: number;
  /** How much of the width the bar takes, from 0 to 1. */
  share: number;
  value: string;
};

/** Named things in order of size, each with its number and a thin bar. */
export function RankedList({
  className,
  label,
  rows,
}: {
  className?: string;
  label: string;
  rows: RankedRow[];
}) {
  return (
    <ul aria-label={label} className={cn("grid gap-3.5", className)}>
      {rows.map((row) => (
        <li className="grid gap-1.5" key={row.key}>
          <div className="flex items-baseline justify-between gap-4 text-sm">
            <span className="min-w-0 truncate">{row.label}</span>
            <span className="flex shrink-0 items-baseline gap-2">
              {row.note ? (
                <span className="text-muted-foreground text-xs tabular-nums">
                  {row.note}
                </span>
              ) : null}
              <span className="font-medium tabular-nums">{row.value}</span>
            </span>
          </div>
          <div
            aria-hidden="true"
            className="h-1 overflow-hidden rounded-full bg-chart-track"
          >
            <div
              className="h-full origin-left rounded-full transition-transform duration-(--duration-entrance) ease-out motion-safe:starting:scale-x-0"
              style={{
                background: row.color ?? "var(--chart-3)",
                opacity: row.opacity,
                transform: `scaleX(${Math.min(Math.max(row.share, 0), 1)})`,
              }}
            />
          </div>
        </li>
      ))}
    </ul>
  );
}
