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
import { BAR_SIZE, shortLabel } from "@/lib/charts";
import { TrendingUpIcon } from "@/lib/icons";

const CHART_CONFIG = {
  runs: { label: "Runs", color: "chart-1" },
} satisfies ChartConfig;

const TopJobsChart = ({ hasProject = true }: { hasProject?: boolean }) => {
  const { data: analytics } = useQuery({
    ...analyticsQueryOptions(24),
    enabled: hasProject,
  });

  const chartData = (analytics?.slowest_jobs ?? [])
    .map((j) => ({
      job: j.job_slug || j.job_id.slice(0, 12),
      runs: j.total_runs,
    }))
    .slice(0, 5);

  const isEmpty = !hasProject || chartData.length === 0;

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle>Top jobs by number of runs</CardTitle>
      </CardHeader>
      <CardContent>
        <div className="h-[240px]">
          {isEmpty ? (
            <ChartEmptyState
              icon={TrendingUpIcon}
              message={
                hasProject
                  ? "No runs yet. Your top jobs will appear here."
                  : "Create a project to see top jobs."
              }
            />
          ) : (
            <BarChart
              barSize={BAR_SIZE}
              config={CHART_CONFIG}
              containerHeight={240}
              data={chartData}
              dataKey="job"
              layout="vertical"
              legend={false}
              xAxisProps={{ allowDecimals: false }}
              yAxisProps={{ tickFormatter: shortLabel, width: 160 }}
            />
          )}
        </div>
      </CardContent>
    </Card>
  );
};

export default TopJobsChart;
