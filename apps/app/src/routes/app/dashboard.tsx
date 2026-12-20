import { createFileRoute } from "@tanstack/react-router";
import ErrorComponent from "@/components/common/error-component";
import DashboardContent from "@/components/dashboard/dashboard-content";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import {
  analyticsQueryOptions as analyticsQueryOptionsFn,
  statsQueryOptions as statsQueryOptionsFn,
} from "@/hooks/api/use-dashboard";
import { runsQueryOptions } from "@/hooks/api/use-runs";
import { projectCostsQueryOptions } from "@/hooks/usage/use-project-costs";
import { readsOrganizationUsage } from "@/lib/organization-usage";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

const statsQueryOptions = statsQueryOptionsFn();
const analyticsQueryOptions = analyticsQueryOptionsFn(24);

/** A slow ClickHouse must not hold the page back, which shows more than analytics. */
const ANALYTICS_WAIT_MS = 1500;
const analyticsWait = () =>
  new Promise((resolve) => setTimeout(resolve, ANALYTICS_WAIT_MS));

export const Route = createFileRoute("/app/dashboard")({
  loader: async ({ context }) => {
    const { session } = context as AppRouteContext;
    const hasProject = !!session.user.activeProjectId;
    const activeProjectId = session.user.activeProjectId ?? null;
    // The page shows more than costs, so it opens without them on an error.
    const canReadUsage =
      hasProject &&
      (await readsOrganizationUsage(context as AppRouteContext).catch(
        () => false
      ));
    if (hasProject) {
      await Promise.allSettled([
        context.queryClient.ensureQueryData(statsQueryOptions),
        Promise.race([
          context.queryClient.ensureQueryData(analyticsQueryOptions),
          analyticsWait(),
        ]),
        context.queryClient.ensureQueryData(runsQueryOptions({ limit: 20 })),
        canReadUsage
          ? context.queryClient.ensureQueryData(projectCostsQueryOptions())
          : undefined,
      ]);
    }
    return { hasProject, activeProjectId, canReadUsage };
  },
  head: () => ({ meta: seo({ title: "Dashboard" }) }),
  errorComponent: ErrorComponent,
  component: RouteComponent,
});

function RouteComponent() {
  usePageEvent("dashboard_viewed");
  const { hasProject, activeProjectId, canReadUsage } = Route.useLoaderData();

  return (
    <DashboardContent
      activeProjectId={activeProjectId}
      canReadUsage={canReadUsage}
      hasProject={hasProject}
    />
  );
}
