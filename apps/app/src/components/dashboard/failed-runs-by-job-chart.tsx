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
import { analyticsQueryOptions } from "@/hooks/api/use-dashboard";
import { BAR_SIZE } from "@/lib/charts";
import { AlertIcon } from "@/lib/icons";

const CHART_CONFIG = {
  failures: { label: "Failures", color: "chart-negative" },
} satisfies ChartConfig;

const FailedRunsByJobChart = ({
  hasProject = true,
}: {
  hasProject?: boolean;
}) => {
  const { data: analytics } = useQuery({
    ...analyticsQueryOptions(24),
    enabled: hasProject,
  });

  const chartData = (analytics?.slowest_jobs ?? []).flatMap((j) =>
    j.failed_runs > 0
      ? [
          {
            job: j.job_slug || j.job_id.slice(0, 12),
            failures: j.failed_runs,
          },
        ]
      : []
  );
  const topChartData = chartData.slice(0, 6);

  const isEmpty = !hasProject || topChartData.length === 0;

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle>Failed runs by job</CardTitle>
      </CardHeader>
      <CardContent>
        <div className="h-[240px]">
          {isEmpty ? (
            <ChartEmptyState
              icon={AlertIcon}
              message={
                hasProject
                  ? "No failures in the last 24 hours."
                  : "Create a project to track job failures."
              }
            />
          ) : (
            <BarChart
              barSize={BAR_SIZE}
              config={CHART_CONFIG}
              containerHeight={240}
              data={topChartData}
              dataKey="job"
              legend={false}
              yAxisProps={{ allowDecimals: false }}
            />
          )}
        </div>
      </CardContent>
    </Card>
  );
};

export default FailedRunsByJobChart;
