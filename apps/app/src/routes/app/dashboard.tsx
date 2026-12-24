import { createFileRoute } from "@tanstack/react-router";
import ErrorComponent from "@/components/common/error-component";
import DashboardContent from "@/components/dashboard/dashboard-content";
import { latestFailuresQueryOptions } from "@/components/dashboard/failing-now-card";
import { recentRunsQueryOptions } from "@/components/dashboard/recent-runs-table";
import { waitingRunsQueryOptions } from "@/components/dashboard/right-now-card";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import {
  failingJobsQueryOptions,
  runsOverviewQueryOptions,
} from "@/hooks/api/use-analytics";
import { statsQueryOptions } from "@/hooks/api/use-dashboard";
import { jobsQueryOptions } from "@/hooks/api/use-jobs";
import { pipelinesQueryOptions } from "@/hooks/api/use-pipelines";
import { workflowsQueryOptions } from "@/hooks/api/use-workflows";
import { projectCostsQueryOptions } from "@/hooks/usage/use-project-costs";
import { readsOrganizationUsage } from "@/lib/organization-usage";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

/** A slow ClickHouse must not hold the page back, which shows more than analytics. */
const ANALYTICS_WAIT_MS = 1500;
const analyticsWait = () =>
  new Promise((resolve) => setTimeout(resolve, ANALYTICS_WAIT_MS));

export const Route = createFileRoute("/app/dashboard")({
  loader: async ({ context }) => {
    const { queryClient } = context;
    const { session } = context as AppRouteContext;
    const activeProjectId = session.user.activeProjectId ?? null;
    if (!activeProjectId) {
      return { activeProjectId, canReadUsage: false, user: session.user };
    }
    const analytics = Promise.allSettled([
      queryClient.ensureQueryData(runsOverviewQueryOptions("24h")),
      queryClient.ensureQueryData(failingJobsQueryOptions("24h")),
    ]);
    const lists = Promise.allSettled([
      queryClient.ensureQueryData(statsQueryOptions()),
      queryClient.ensureQueryData(waitingRunsQueryOptions()),
      queryClient.ensureQueryData(recentRunsQueryOptions()),
      queryClient.ensureQueryData(latestFailuresQueryOptions()),
      // The names of what ran, which would otherwise show as ids first.
      queryClient.ensureQueryData(jobsQueryOptions({ limit: 100 })),
      queryClient.ensureQueryData(pipelinesQueryOptions({ limit: 100 })),
      queryClient.ensureQueryData(workflowsQueryOptions()),
    ]);
    // The page shows more than costs, so it opens without them on an error.
    const canReadUsage = await readsOrganizationUsage(
      context as AppRouteContext
    ).catch(() => false);
    await Promise.allSettled([
      Promise.race([analytics, analyticsWait()]),
      lists,
      canReadUsage
        ? queryClient.ensureQueryData(projectCostsQueryOptions())
        : undefined,
    ]);
    return { activeProjectId, canReadUsage, user: session.user };
  },
  head: () => ({ meta: seo({ title: "Dashboard" }) }),
  errorComponent: ErrorComponent,
  component: RouteComponent,
});

function RouteComponent() {
  usePageEvent("dashboard_viewed");
  return <DashboardContent {...Route.useLoaderData()} />;
}
