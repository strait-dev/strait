import type { ChartConfig } from "@setluca/ui/components/chart";
import { LineChart } from "@setluca/ui/components/charts";
import { ChartTooltip } from "@/components/charts/chart-tooltip";
import { CHART_ENTRANCE } from "@/components/charts/entrance";
import {
  type Bucket,
  formatBucket,
  formatBucketTick,
  formatRate,
  type RunBucket,
  rateAxisStart,
  successRate,
} from "@/lib/charts";
import { statusColor } from "@/lib/status-color";

const COLOR = statusColor("completed");
const CONFIG = {
  rate: { label: "Success rate", color: COLOR },
} satisfies ChartConfig;

type Point = RunBucket & { alone: boolean; rate: number | null };

/** A point between two stretches without runs has no line to be on, so it is drawn as a dot. */
function points(buckets: RunBucket[]): Point[] {
  const rates = buckets.map(successRate);
  return buckets.map((bucket, index) => ({
    ...bucket,
    rate: rates[index],
    alone:
      rates[index] !== null &&
      (rates[index - 1] ?? null) === null &&
      (rates[index + 1] ?? null) === null,
  }));
}

/** The success rate of each hour or day. The line breaks where nothing ran. */
export function SuccessRateChart({
  bucket,
  buckets,
  height,
}: {
  bucket: Bucket;
  buckets: RunBucket[];
  height: number;
}) {
  const data = points(buckets);
  const start = rateAxisStart(data.map(({ rate }) => rate));
  return (
    <div className={CHART_ENTRANCE} style={{ height }}>
      <LineChart
        cartesianGridProps={{ strokeDasharray: "0", vertical: false }}
        config={CONFIG}
        containerHeight={height}
        data={data}
        dataKey="period"
        legend={false}
        lineProps={{
          activeDot: { r: 4, stroke: "var(--card)", strokeWidth: 2 },
          dot: ({ cx, cy, index, payload }) =>
            payload.alone ? (
              <circle cx={cx} cy={cy} fill={COLOR} key={index} r={3} />
            ) : (
              <g key={index} />
            ),
          isAnimationActive: false,
          type: "linear",
        }}
        tooltip={({ active, payload }) => {
          const point: Point | undefined = payload?.[0]?.payload;
          return active && point ? (
            <ChartTooltip
              note={
                point.total === 0
                  ? "No runs"
                  : `${point.completed.toLocaleString()} of ${point.total.toLocaleString()} runs completed`
              }
              rows={
                point.rate === null
                  ? []
                  : [
                      {
                        color: COLOR,
                        label: "Success rate",
                        value: formatRate(point.rate),
                      },
                    ]
              }
              title={formatBucket(point.period, bucket)}
            />
          ) : null;
        }}
        tooltipProps={{ filterNull: false, isAnimationActive: false }}
        xAxisProps={{
          interval: "equidistantPreserveStart",
          minTickGap: 32,
          tick: { transform: "translate(0, 6)" },
          tickFormatter: (period: string) => formatBucketTick(period, bucket),
        }}
        yAxisProps={{
          domain: [start, 100],
          ticks: [start, (start + 100) / 2, 100],
          tickFormatter: (value: number) => `${Math.round(value)}%`,
          width: 44,
        }}
      />
    </div>
  );
}
