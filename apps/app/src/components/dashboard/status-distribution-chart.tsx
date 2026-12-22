import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import { ChartEmptyState } from "@setluca/ui/components/chart-empty-state";
import { useQuery } from "@tanstack/react-query";
import { StatusDonut } from "@/components/common/status-donut";
import { analyticsQueryOptions } from "@/hooks/api/use-dashboard";
import { CheckCircleIcon } from "@/lib/icons";

const StatusDistributionChart = ({
  hasProject = true,
}: {
  hasProject?: boolean;
}) => {
  const { data: analytics } = useQuery({
    ...analyticsQueryOptions(24),
    enabled: hasProject,
  });

  const throughput = analytics?.throughput;
  const chartData = throughput
    ? [
        { name: "Completed" as const, value: throughput.completed },
        { name: "Failed" as const, value: throughput.failed },
        { name: "Timed out" as const, value: throughput.timed_out },
        { name: "Canceled" as const, value: throughput.canceled },
      ]
    : [];

  const total = chartData.reduce((sum, d) => sum + d.value, 0);
  const isEmpty = !hasProject || total === 0;

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle>Status distribution</CardTitle>
      </CardHeader>
      <CardContent>
        {isEmpty ? (
          <div className="h-[240px]">
            <ChartEmptyState
              icon={CheckCircleIcon}
              message={
                hasProject
                  ? "No runs recorded yet. Data will appear after your first run."
                  : "Create a project to see status distribution."
              }
            />
          </div>
        ) : (
          <StatusDonut data={chartData} />
        )}
      </CardContent>
    </Card>
  );
};

export default StatusDistributionChart;
