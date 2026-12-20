import { CHART_COLORS } from "@strait/ui/components/chart";
import { MetricCard } from "@strait/ui/components/metric-card";
import { Shell } from "@strait/ui/components/shell";
import { useQuery } from "@tanstack/react-query";
import AnalyticsNotice from "@/components/common/analytics-notice";
import InlineError from "@/components/common/inline-error";
import { QueryErrorBoundary } from "@/components/common/query-error-boundary";
import FailedRunsByJobChart from "@/components/dashboard/failed-runs-by-job-chart";
import LiveActivityFeed from "@/components/dashboard/live-activity-feed";
import ProjectCostCard from "@/components/dashboard/project-cost-card";
import QueueHealthChart from "@/components/dashboard/queue-health-chart";
import RecentRunsTable from "@/components/dashboard/recent-runs-table";
import RunDurationTrendsChart from "@/components/dashboard/run-duration-trends-chart";
import RunsChart from "@/components/dashboard/runs-chart";
import StatusDistributionChart from "@/components/dashboard/status-distribution-chart";
import ThroughputChart from "@/components/dashboard/throughput-chart";
import TopJobsChart from "@/components/dashboard/top-jobs-chart";
import {
  analyticsQueryOptions as analyticsQueryOptionsFn,
  statsQueryOptions as statsQueryOptionsFn,
} from "@/hooks/api/use-dashboard";
import {
  ActivityIcon,
  AlertIcon,
  CheckCircleIcon,
  ClockIcon,
} from "@/lib/icons";

const statsQueryOptions = statsQueryOptionsFn();
const analyticsQueryOptions = analyticsQueryOptionsFn(24);

const DashboardContent = ({
  hasProject,
  activeProjectId,
  canReadUsage,
}: {
  hasProject: boolean;
  activeProjectId: string | null;
  /** Only an owner or admin of the organization sees its costs. */
  canReadUsage: boolean;
}) => {
  const { data: stats } = useQuery({
    ...statsQueryOptions,
    enabled: hasProject,
  });
  const {
    data: analytics,
    error: analyticsError,
    refetch: refetchAnalytics,
  } = useQuery({
    ...analyticsQueryOptions,
    enabled: hasProject,
  });
  // Without an answer there is no number to show, and a zero would be a wrong one.
  const hasAnalytics = !(hasProject && analytics === undefined);
  const metric = (value: string) => {
    if (hasAnalytics) {
      return value;
    }
    return analyticsError ? "n/a" : "...";
  };

  const queued = stats?.queued ?? 0;
  const running = stats?.running ?? 0;
  const scheduled = stats?.scheduled ?? 0;
  const totalActive = queued + running + scheduled;

  const throughput = analytics?.throughput;
  const health = analytics?.health_summary;
  const totalRuns = throughput
    ? throughput.completed +
      throughput.failed +
      throughput.timed_out +
      throughput.canceled
    : 0;
  const successRate = health?.success_rate ? health.success_rate * 100 : 0;
  const failedRuns = throughput?.failed ?? 0;

  return (
    <Shell>
      <h1 className="sr-only">Dashboard</h1>
      <h2 className="font-medium text-muted-foreground text-xs uppercase tracking-wider">
        Overview
      </h2>
      <div className="grid grid-cols-2 gap-4 sm:grid-cols-4">
        <MetricCard
          color={CHART_COLORS["chart-3"]}
          icon={ActivityIcon}
          title="Total runs (24h)"
          value={metric(totalRuns.toLocaleString())}
        />
        <MetricCard
          color={CHART_COLORS["chart-1"]}
          icon={CheckCircleIcon}
          title="Success rate"
          value={metric(`${successRate.toFixed(1)}%`)}
        />
        <MetricCard
          color={CHART_COLORS["chart-2"]}
          icon={AlertIcon}
          title="Failed runs"
          value={metric(failedRuns.toLocaleString())}
        />
        <MetricCard
          color={CHART_COLORS["chart-5"]}
          icon={ClockIcon}
          title="Queued"
          value={totalActive.toLocaleString()}
        />
      </div>

      {/* Row 2: Run activity + Status distribution */}
      {hasAnalytics && (
        <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
          <div className="lg:col-span-2">
            <RunsChart hasProject={hasProject} />
          </div>
          <StatusDistributionChart hasProject={hasProject} />
        </div>
      )}
      {!hasAnalytics && analyticsError && (
        <AnalyticsNotice
          error={analyticsError}
          onRetry={() => refetchAnalytics()}
        />
      )}

      {/* Project Cost Card */}
      {activeProjectId && canReadUsage && (
        <QueryErrorBoundary
          fallback={({ resetErrorBoundary }) => (
            <InlineError
              message="Failed to load project costs"
              onRetry={resetErrorBoundary}
            />
          )}
        >
          <ProjectCostCard activeProjectId={activeProjectId} />
        </QueryErrorBoundary>
      )}

      {/* Row 3: Failed runs by Job + Duration Trends */}
      {hasAnalytics && (
        <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
          <FailedRunsByJobChart hasProject={hasProject} />
          <RunDurationTrendsChart hasProject={hasProject} />
        </div>
      )}

      {/* Row 4: Top Jobs + Throughput + Queue health */}
      <div
        className={
          hasAnalytics
            ? "grid grid-cols-1 gap-4 lg:grid-cols-3"
            : "grid grid-cols-1 gap-4"
        }
      >
        {hasAnalytics && (
          <>
            <TopJobsChart hasProject={hasProject} />
            <ThroughputChart hasProject={hasProject} />
          </>
        )}
        <QueueHealthChart hasProject={hasProject} />
      </div>

      {/* Row 5: Recent runs + Activity Feed */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
        <div className="lg:col-span-2">
          <RecentRunsTable hasProject={hasProject} />
        </div>
        <LiveActivityFeed hasProject={hasProject} />
      </div>
    </Shell>
  );
};

export default DashboardContent;
