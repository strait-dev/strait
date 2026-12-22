import { HugeiconsIcon } from "@hugeicons/react";
import { Shell } from "@setluca/ui/components/shell";
import { Skeleton } from "@setluca/ui/components/skeleton";
import {
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "@setluca/ui/components/tabs";
import { createFileRoute } from "@tanstack/react-router";
import { lazy, Suspense } from "react";
import DefaultCatchBoundary from "@/components/common/default-catch-boundary";
import InlineError from "@/components/common/inline-error";
import NotFound from "@/components/common/not-found";
import { QueryErrorBoundary } from "@/components/common/query-error-boundary";
import { ProjectLimits } from "@/components/usage/project-limits";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import { anomalyAlertsQueryOptions } from "@/hooks/usage/use-anomaly-alerts";
import { anomalyConfigQueryOptions } from "@/hooks/usage/use-anomaly-config";
import { projectCostsQueryOptions } from "@/hooks/usage/use-project-costs";
import { AlertIcon, BriefcaseIcon } from "@/lib/icons";
import { readsOrganizationUsage } from "@/lib/organization-usage";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

const ProjectCostsTab = lazy(
  () => import("@/components/usage/project-costs-tab")
);
const AnomalyAlertsTab = lazy(
  () => import("@/components/usage/anomaly-alerts-tab")
);

const tabFallback = <Skeleton className="h-64" />;

export const Route = createFileRoute("/app/usage/")({
  loader: async ({ context }) => {
    const ctx = context as AppRouteContext;
    const { session } = ctx;
    const hasProject = !!session.user.activeProjectId;
    const canReadUsage = await readsOrganizationUsage(ctx);
    if (!canReadUsage) {
      return { canReadUsage, hasProject, session };
    }
    await Promise.allSettled([
      ctx.queryClient.ensureQueryData(projectCostsQueryOptions()),
      ctx.queryClient.ensureQueryData(anomalyAlertsQueryOptions()),
      ctx.queryClient.ensureQueryData(anomalyConfigQueryOptions()),
    ]);
    return { canReadUsage, hasProject, session };
  },
  head: () => ({ meta: seo({ title: "Usage" }) }),
  errorComponent: DefaultCatchBoundary,
  notFoundComponent: () => <NotFound />,
  component: RouteComponent,
});

function RouteComponent() {
  usePageEvent("usage_viewed");
  const { canReadUsage, hasProject, session } = Route.useLoaderData();
  const { permissions } = useProjectPermissions(session.user.activeProjectId);

  return (
    <Shell>
      <div className="flex w-full flex-col gap-6">
        <div>
          <h1 className="text-balance text-h4">Usage</h1>
          <p className="text-muted-foreground text-sm">
            See the limits of your project, what each project costs, and cost
            anomalies.
          </p>
        </div>

        {hasProject && permissions.canReadUsage ? <ProjectLimits /> : null}

        {canReadUsage ? (
          <UsageTabs />
        ) : (
          <p className="text-muted-foreground text-sm">
            Only an owner or admin of your organization sees its costs.
          </p>
        )}
      </div>
    </Shell>
  );
}

function UsageTabs() {
  return (
    <Tabs className="w-full" defaultValue="projects">
      <TabsList>
        <TabsTrigger className="flex items-center gap-2" value="projects">
          <HugeiconsIcon className="size-4" icon={BriefcaseIcon} />
          Project costs
        </TabsTrigger>
        <TabsTrigger className="flex items-center gap-2" value="alerts">
          <HugeiconsIcon className="size-4" icon={AlertIcon} />
          Anomalies
        </TabsTrigger>
      </TabsList>

      <TabsContent className="mt-6 space-y-6" value="projects">
        <QueryErrorBoundary
          fallback={({ resetErrorBoundary }) => (
            <InlineError
              message="Failed to load project costs"
              onRetry={resetErrorBoundary}
            />
          )}
        >
          <Suspense fallback={tabFallback}>
            <ProjectCostsTab />
          </Suspense>
        </QueryErrorBoundary>
      </TabsContent>

      <TabsContent className="mt-6 space-y-6" value="alerts">
        <QueryErrorBoundary
          fallback={({ resetErrorBoundary }) => (
            <InlineError
              message="Failed to load anomaly alerts"
              onRetry={resetErrorBoundary}
            />
          )}
        >
          <Suspense fallback={tabFallback}>
            <AnomalyAlertsTab />
          </Suspense>
        </QueryErrorBoundary>
      </TabsContent>
    </Tabs>
  );
}
