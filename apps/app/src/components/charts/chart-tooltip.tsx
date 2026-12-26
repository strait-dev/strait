import type { ReactNode } from "react";

export type TooltipRow = {
  /** The color of the mark. A row without one explains the row above it. */
  color?: string;
  label: string;
  opacity?: number;
  value: ReactNode;
};

/** What a chart says about the point under the pointer. */
export function ChartTooltip({
  note,
  rows,
  title,
}: {
  note?: string;
  rows: TooltipRow[];
  title: ReactNode;
}) {
  return (
    <div className="grid min-w-44 gap-1.5 rounded-lg border bg-popover px-3 py-2 text-popover-foreground text-xs shadow-md">
      <p className="text-muted-foreground">{title}</p>
      <ul className="grid gap-1">
        {rows.map(({ color, label, opacity, value }) => (
          <li className="flex items-center gap-2" key={label}>
            <span
              aria-hidden="true"
              className="h-2.5 w-0.5 shrink-0 rounded-full"
              style={{ background: color, opacity }}
            />
            <span className="font-medium tabular-nums">{value}</span>
            <span className="text-muted-foreground">{label}</span>
          </li>
        ))}
      </ul>
      {note ? <p className="text-muted-foreground">{note}</p> : null}
    </div>
  );
}
