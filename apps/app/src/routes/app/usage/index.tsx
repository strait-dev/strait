import { HugeiconsIcon } from "@hugeicons/react";
import { Shell } from "@strait/ui/components/shell";
import { Skeleton } from "@strait/ui/components/skeleton";
import {
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "@strait/ui/components/tabs";
import { createFileRoute } from "@tanstack/react-router";
import { lazy, Suspense } from "react";
import DefaultCatchBoundary from "@/components/common/default-catch-boundary";
import InlineError from "@/components/common/inline-error";
import NotFound from "@/components/common/not-found";
import { QueryErrorBoundary } from "@/components/common/query-error-boundary";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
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
    const canReadUsage = await readsOrganizationUsage(ctx);
    if (!canReadUsage) {
      return { canReadUsage };
    }
    await Promise.allSettled([
      ctx.queryClient.ensureQueryData(projectCostsQueryOptions()),
      ctx.queryClient.ensureQueryData(anomalyAlertsQueryOptions()),
      ctx.queryClient.ensureQueryData(anomalyConfigQueryOptions()),
    ]);
    return { canReadUsage };
  },
  head: () => ({ meta: seo({ title: "Usage" }) }),
  errorComponent: DefaultCatchBoundary,
  notFoundComponent: () => <NotFound />,
  component: RouteComponent,
});

function RouteComponent() {
  usePageEvent("usage_viewed");
  const { canReadUsage } = Route.useLoaderData();

  return (
    <Shell>
      <div className="flex w-full flex-col gap-6">
        <div>
          <h1 className="text-balance font-normal text-xl tracking-tight">
            Usage
          </h1>
          <p className="text-muted-foreground text-sm">
            Track run cost per project, set monthly budgets, and review cost
            anomalies.
          </p>
        </div>

        {canReadUsage ? (
          <UsageTabs />
        ) : (
          <p className="text-muted-foreground text-sm">
            Only an owner or admin of your organization sees its usage.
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
