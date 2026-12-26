import type { ChartConfig } from "@setluca/ui/components/chart";
import { BarChart } from "@setluca/ui/components/charts";
import type { ReactNode } from "react";
import { CHART_ENTRANCE } from "@/components/charts/entrance";
import { BAR_SIZE } from "@/lib/charts";

const GAP = 2;
const RADIUS = 4;
const MIN_HEIGHT = 2;

export type ColumnSeries<Key extends string> = {
  color: string;
  key: Key;
  label: string;
  opacity?: number;
};

type SegmentProps = {
  height?: number;
  width?: number;
  x?: number;
  y?: number;
};

/**
 * One part of a column. It gives up two pixels to the part above it, only the top part has round corners, and even one
 * run among thousands is drawn.
 */
function Segment({
  color,
  height = 0,
  isTop,
  opacity,
  width = 0,
  x = 0,
  y = 0,
}: SegmentProps & { color: string; isTop: boolean; opacity?: number }) {
  if (height <= 0 || width <= 0) {
    return null;
  }
  const drawn = Math.max(isTop ? height : height - GAP, MIN_HEIGHT);
  const bottom = y + height;
  const top = bottom - drawn;
  const radius = isTop ? Math.min(RADIUS, width / 2, drawn) : 0;
  return (
    <path
      d={`M${x},${bottom}V${top + radius}Q${x},${top} ${x + radius},${top}H${x + width - radius}Q${x + width},${top} ${x + width},${top + radius}V${bottom}Z`}
      fill={color}
      fillOpacity={opacity}
    />
  );
}

type ColumnChartProps<Row extends Record<string, unknown>> = {
  data: Row[];
  dataKey: keyof Row & string;
  formatTick?: (value: string) => string;
  formatValue?: (value: number) => string;
  height: number;
  renderTooltip: (row: Row) => ReactNode;
  /** From the baseline up. */
  series: ColumnSeries<keyof Row & string>[];
};

/** Columns over time or over ordered groups. More than one series is stacked. */
export function ColumnChart<Row extends Record<string, unknown>>({
  data,
  dataKey,
  formatTick,
  formatValue = (value) => value.toLocaleString(),
  height,
  renderTooltip,
  series,
}: ColumnChartProps<Row>) {
  const config: ChartConfig = Object.fromEntries(
    series.map(({ color, key, label }) => [key, { color, label }])
  );
  const topOf = (row: Row) =>
    series.filter(({ key }) => Number(row[key]) > 0).at(-1)?.key;
  return (
    <div className={CHART_ENTRANCE} style={{ height }}>
      <BarChart
        barProps={{
          isAnimationActive: false,
          maxBarSize: BAR_SIZE,
          // The library fades the other series on a click, which would replace the colors.
          onClick: undefined,
          shape: (bar: SegmentProps & { dataKey?: unknown; payload?: Row }) => {
            const part = series.find(({ key }) => key === bar.dataKey);
            return part && bar.payload ? (
              <Segment
                color={part.color}
                height={bar.height}
                isTop={topOf(bar.payload) === part.key}
                opacity={part.opacity}
                width={bar.width}
                x={bar.x}
                y={bar.y}
              />
            ) : (
              <g />
            );
          },
        }}
        cartesianGridProps={{ strokeDasharray: "0", vertical: false }}
        chartProps={{ barCategoryGap: "18%" }}
        config={config}
        containerHeight={height}
        data={data}
        dataKey={dataKey}
        legend={false}
        tooltip={({ active, payload }) =>
          active && payload?.[0] ? renderTooltip(payload[0].payload) : null
        }
        tooltipProps={{
          cursor: { fill: "var(--muted)", opacity: 0.6, stroke: "none" },
          isAnimationActive: false,
        }}
        type="stacked"
        xAxisProps={{
          // Time can skip a label, a group cannot.
          interval: formatTick ? "equidistantPreserveStart" : 0,
          minTickGap: 32,
          tick: { transform: "translate(0, 6)" },
          tickFormatter: formatTick,
        }}
        yAxisProps={{
          allowDecimals: false,
          domain: [0, "auto"],
          tickCount: 4,
          tickFormatter: formatValue,
          width: 44,
        }}
      />
    </div>
  );
}
