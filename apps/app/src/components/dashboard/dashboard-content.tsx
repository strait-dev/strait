import { Shell } from "@setluca/ui/components/shell";
import { RunsOverviewCard } from "@/components/charts/runs-overview";
import InlineError from "@/components/common/inline-error";
import NoProjectState from "@/components/common/no-project-state";
import { PageHeading } from "@/components/common/page-heading";
import { QueryErrorBoundary } from "@/components/common/query-error-boundary";
import FailingNowCard from "@/components/dashboard/failing-now-card";
import ProjectCostCard from "@/components/dashboard/project-cost-card";
import RecentRunsTable from "@/components/dashboard/recent-runs-table";
import RightNowCard from "@/components/dashboard/right-now-card";
import type { AuthUser } from "@/routes/__root";

/** Whether the project is healthy, then where it is not, then what goes on now. */
const DashboardContent = ({
  activeProjectId,
  canReadUsage,
  user,
}: {
  activeProjectId: string | null;
  /** Only an owner or admin of the organization sees its costs. */
  canReadUsage: boolean;
  user: AuthUser;
}) => (
  <Shell>
    <PageHeading
      description="The last 24 hours of this project."
      title="Dashboard"
    />
    {activeProjectId ? (
      <div className="grid gap-4">
        <RunsOverviewCard period="24h" />
        <div className="grid grid-cols-1 items-start gap-4 lg:grid-cols-[minmax(0,2fr)_minmax(0,1fr)]">
          <FailingNowCard />
          <div className="grid gap-4">
            <RightNowCard />
            {canReadUsage ? (
              <QueryErrorBoundary
                fallback={({ resetErrorBoundary }) => (
                  <InlineError
                    message="The cost of this project could not be loaded."
                    onRetry={resetErrorBoundary}
                  />
                )}
              >
                <ProjectCostCard activeProjectId={activeProjectId} />
              </QueryErrorBoundary>
            ) : null}
          </div>
        </div>
        <RecentRunsTable />
      </div>
    ) : (
      <NoProjectState user={user} />
    )}
  </Shell>
);

export default DashboardContent;
