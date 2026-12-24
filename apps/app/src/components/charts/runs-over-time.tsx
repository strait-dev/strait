import { Link } from "@tanstack/react-router";
import { ChartTooltip } from "@/components/charts/chart-tooltip";
import { ColumnChart } from "@/components/charts/column-chart";
import type { RunStatus } from "@/hooks/api/types";
import {
  type Bucket,
  formatBucket,
  formatBucketTick,
  type RunBucket,
  type RunTotals,
} from "@/lib/charts";
import { statusColor } from "@/lib/status-color";

type SeriesKey = "failed" | "completed" | "stopped";

/**
 * From the baseline up. Failures sit on it, so that they compare from one column to the next. Completed runs are paler:
 * at full strength the green and the red of the light theme look the same to a color-blind person.
 */
const SERIES: {
  color: string;
  key: SeriesKey;
  label: string;
  opacity: number;
  statuses: RunStatus[];
}[] = [
  {
    key: "failed",
    label: "Failed",
    color: statusColor("failed"),
    opacity: 1,
    statuses: ["failed", "dead_letter", "timed_out"],
  },
  {
    key: "completed",
    label: "Completed",
    color: statusColor("completed"),
    opacity: 0.6,
    statuses: ["completed"],
  },
  {
    key: "stopped",
    label: "Canceled or expired",
    color: statusColor("canceled"),
    opacity: 0.5,
    statuses: ["canceled", "expired"],
  },
];

/** The name of each color with its number. It opens the runs, which the list cannot limit to a time. */
export function RunsLegend({ totals }: { totals: RunTotals }) {
  return (
    <ul className="flex flex-wrap gap-x-5 gap-y-2 text-sm">
      {SERIES.map(({ color, key, label, opacity, statuses }) => (
        <li key={key}>
          <Link
            className="group flex items-center gap-2 rounded-sm"
            search={{ status: statuses, nested: true }}
            to="/app/runs"
          >
            <span
              aria-hidden="true"
              className="size-2.5 shrink-0 rounded-[3px]"
              style={{ background: color, opacity }}
            />
            <span className="text-muted-foreground group-hover:text-foreground group-hover:underline">
              {label}
            </span>{" "}
            <span className="font-medium tabular-nums">
              {totals[key].toLocaleString()}
            </span>
          </Link>
        </li>
      ))}
    </ul>
  );
}

export function RunsOverTime({
  bucket,
  buckets,
  height,
}: {
  bucket: Bucket;
  buckets: RunBucket[];
  height: number;
}) {
  return (
    <>
      <ColumnChart
        data={buckets}
        dataKey="period"
        formatTick={(period) => formatBucketTick(period, bucket)}
        height={height}
        renderTooltip={(row) => (
          <ChartTooltip
            note={
              row.timed_out > 0
                ? `${row.timed_out.toLocaleString()} of the failed runs timed out`
                : undefined
            }
            rows={SERIES.map(({ color, key, label, opacity }) => ({
              color,
              label,
              opacity,
              value: row[key].toLocaleString(),
            }))}
            title={formatBucket(row.period, bucket)}
          />
        )}
        series={SERIES}
      />
      {/* A table does not take the size of `sr-only` itself. */}
      <div className="sr-only">
        <table>
          <caption>Runs over time</caption>
          <thead>
            <tr>
              <th scope="col">Time</th>
              {SERIES.map(({ key, label }) => (
                <th key={key} scope="col">
                  {label}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {buckets.map((row) => (
              <tr key={row.period}>
                <th scope="row" suppressHydrationWarning>
                  {formatBucket(row.period, bucket)}
                </th>
                {SERIES.map(({ key }) => (
                  <td key={key}>{row[key]}</td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </>
  );
}
