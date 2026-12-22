import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import type { ChartConfig } from "@setluca/ui/components/chart";
import { ChartEmptyState } from "@setluca/ui/components/chart-empty-state";
import { BarChart } from "@setluca/ui/components/charts";
import { useQuery } from "@tanstack/react-query";
import {
  analyticsQueryOptions,
  statsQueryOptions,
} from "@/hooks/api/use-dashboard";
import { BAR_SIZE } from "@/lib/charts";
import { ClockIcon } from "@/lib/icons";

const CHART_CONFIG = {
  count: {
    label: "Count",
    color: "chart-1",
  },
} satisfies ChartConfig;

const formatItems = (value: number) => `${value.toLocaleString()} items`;

const QueueHealthChart = ({ hasProject = true }: { hasProject?: boolean }) => {
  const { data: stats } = useQuery({
    ...statsQueryOptions(),
    enabled: hasProject,
  });
  const { data: analytics } = useQuery({
    ...analyticsQueryOptions(24),
    enabled: hasProject,
  });

  const health = analytics?.health_summary;
  const chartData = [
    { metric: "Queued", count: stats?.queued ?? 0 },
    { metric: "Running", count: stats?.running ?? 0 },
    { metric: "Scheduled", count: stats?.scheduled ?? 0 },
    // Counted with the analytics, so left out when those have no answer.
    ...(health
      ? [
          { metric: "Active jobs", count: health.active_jobs },
          { metric: "Total jobs", count: health.total_jobs },
        ]
      : []),
  ];

  const total = chartData.reduce((sum, d) => sum + d.count, 0);
  const isEmpty = !hasProject || total === 0;

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle>Queue health</CardTitle>
      </CardHeader>
      <CardContent>
        <div className="h-[240px]">
          {isEmpty ? (
            <ChartEmptyState
              icon={ClockIcon}
              message={
                hasProject
                  ? "No queue activity yet. Jobs will appear here once created."
                  : "Create a project to monitor queue health."
              }
            />
          ) : (
            <BarChart
              barSize={BAR_SIZE}
              config={CHART_CONFIG}
              containerHeight={240}
              data={chartData}
              dataKey="metric"
              legend={false}
              valueFormatter={formatItems}
              yAxisProps={{ allowDecimals: false }}
            />
          )}
        </div>
      </CardContent>
    </Card>
  );
};

export default QueueHealthChart;
