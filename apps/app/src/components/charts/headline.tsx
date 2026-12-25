import {
  MetricCardDelta,
  type MetricCardDeltaProps,
} from "@setluca/ui/components/metric-card";
import { cn } from "@setluca/ui/utils";
import type { ReactNode } from "react";
import type { Change } from "@/lib/charts";

type Good = "up" | "down" | "either";

/** Whether a move is good news depends on the number: more failures are not. */
export function changeVariant(
  { direction }: Change,
  good: Good
): NonNullable<MetricCardDeltaProps["variant"]> {
  if (direction === "neutral" || good === "either") {
    return "secondary";
  }
  return direction === good ? "success" : "destructive";
}

type HeadlineProps = {
  change: Change | null;
  className?: string;
  /** What the change is held against. */
  comparedTo: string;
  /** Which way is good news. */
  good: Good;
  label: string;
  /** The one number the page leads with. */
  lead?: boolean;
  /** Said in place of the change when there is nothing to compare with. */
  noChange: string;
  /** The trend, or a second number where the API gives no trend. */
  trend?: ReactNode;
  value: string;
};

/** One number of a period, with its trend and how it moved. */
export function Headline({
  change,
  className,
  comparedTo,
  good,
  label,
  lead = false,
  noChange,
  trend,
  value,
}: HeadlineProps) {
  return (
    <div className={cn("flex min-w-0 flex-col gap-1", className)}>
      <dt className="text-description text-muted-foreground">{label}</dt>
      <dd
        className={cn(
          "font-medium",
          lead ? "text-4xl sm:text-5xl" : "text-2xl sm:text-3xl"
        )}
      >
        {value}
      </dd>
      <dd className="flex min-h-5 items-center">
        {change ? (
          <MetricCardDelta
            direction={change.direction}
            label={comparedTo}
            value={0}
            valueFormatter={() => change.text}
            variant={changeVariant(change, good)}
          />
        ) : (
          <span className="text-muted-foreground text-xs">{noChange}</span>
        )}
      </dd>
      {trend ? <dd className="mt-auto pt-2">{trend}</dd> : null}
    </div>
  );
}
