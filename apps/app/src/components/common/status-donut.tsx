import type { ChartConfig } from "@setluca/ui/components/chart";
import { DonutChart } from "@setluca/ui/components/charts";

const CHART_CONFIG = {
  Completed: { label: "Completed", color: "chart-positive" },
  Failed: { label: "Failed", color: "chart-negative" },
  "Timed out": { label: "Timed out", color: "chart-caution" },
  Canceled: { label: "Canceled", color: "chart-neutral" },
} satisfies ChartConfig;

type Status = keyof typeof CHART_CONFIG;

const DOT_CLASS_NAMES: Record<Status, string> = {
  Completed: "bg-chart-positive",
  Failed: "bg-chart-negative",
  "Timed out": "bg-chart-caution",
  Canceled: "bg-chart-neutral",
};

/** How many runs ended in each status, as a ring and as a list that names every color of it. */
export function StatusDonut({
  data,
}: {
  data: { name: Status; value: number }[];
}) {
  const total = data.reduce((sum, { value }) => sum + value, 0);
  return (
    <div className="flex flex-col items-center gap-6 sm:flex-row">
      <div className="h-[200px] w-full min-w-0 flex-1">
        <DonutChart
          config={CHART_CONFIG}
          containerHeight={200}
          data={data}
          dataKey="value"
          nameKey="name"
          // The list has the same numbers, and the ring has no name to read out.
          pieProps={{ rootTabIndex: -1 }}
          valueFormatter={(value) => value.toLocaleString()}
        />
      </div>
      <ul className="w-full divide-y text-sm sm:w-56">
        {data.map(({ name, value }) => (
          <li className="flex items-center gap-2 py-2" key={name}>
            <span
              aria-hidden="true"
              className={`size-2 shrink-0 rounded-full ${DOT_CLASS_NAMES[name]}`}
            />
            <span className="min-w-0 flex-1">{name}</span>
            <span className="tabular-nums">{value.toLocaleString()}</span>
            <span className="w-14 text-right text-muted-foreground tabular-nums">
              {total > 0 ? ((value / total) * 100).toFixed(1) : "0.0"}%
            </span>
          </li>
        ))}
      </ul>
    </div>
  );
}
