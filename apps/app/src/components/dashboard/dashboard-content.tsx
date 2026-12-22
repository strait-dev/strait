import { MetricCard } from "@setluca/ui/components/metric-card";
import { Shell } from "@setluca/ui/components/shell";
import { useQuery } from "@tanstack/react-query";
import AnalyticsNotice from "@/components/common/analytics-notice";
import InlineError from "@/components/common/inline-error";
import { PageHeading } from "@/components/common/page-heading";
import { QueryErrorBoundary } from "@/components/common/query-error-boundary";
import FailedRunsByJobChart from "@/components/dashboard/failed-runs-by-job-chart";
import LiveActivityFeed from "@/components/dashboard/live-activity-feed";
import ProjectCostCard from "@/components/dashboard/project-cost-card";
import QueueHealthChart from "@/components/dashboard/queue-health-chart";
import RecentRunsTable from "@/components/dashboard/recent-runs-table";
import RunDurationTrendsChart from "@/components/dashboard/run-duration-trends-chart";
import StatusDistributionChart from "@/components/dashboard/status-distribution-chart";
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
    return analyticsError ? "n/a" : "…";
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
      <PageHeading
        description="The last 24 hours of this project."
        title="Dashboard"
      />
      <div className="grid grid-cols-2 gap-4 sm:grid-cols-4">
        <MetricCard
          icon={ActivityIcon}
          title="Total runs (24h)"
          value={metric(totalRuns.toLocaleString())}
        />
        <MetricCard
          icon={CheckCircleIcon}
          title="Success rate"
          value={metric(`${successRate.toFixed(1)}%`)}
        />
        <MetricCard
          icon={AlertIcon}
          title="Failed runs"
          value={metric(failedRuns.toLocaleString())}
        />
        <MetricCard
          icon={ClockIcon}
          title="Queued"
          value={totalActive.toLocaleString()}
        />
      </div>

      {!hasAnalytics && analyticsError && (
        <AnalyticsNotice
          error={analyticsError}
          onRetry={() => refetchAnalytics()}
        />
      )}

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

      {hasAnalytics && (
        <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
          <StatusDistributionChart hasProject={hasProject} />
          <FailedRunsByJobChart hasProject={hasProject} />
          <RunDurationTrendsChart hasProject={hasProject} />
          <TopJobsChart hasProject={hasProject} />
        </div>
      )}

      <div className="grid grid-cols-1 items-start gap-4 lg:grid-cols-3">
        <div className="lg:col-span-2">
          <RecentRunsTable hasProject={hasProject} />
        </div>
        <div className="flex flex-col gap-4">
          <QueueHealthChart hasProject={hasProject} />
          <LiveActivityFeed hasProject={hasProject} />
        </div>
      </div>
    </Shell>
  );
};

export default DashboardContent;
