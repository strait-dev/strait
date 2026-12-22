import { Badge } from "@setluca/ui/components/badge";
import { Button } from "@setluca/ui/components/button";
import { Shell } from "@setluca/ui/components/shell";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { zodValidator } from "@tanstack/zod-adapter";
import { useState } from "react";
import { z } from "zod/v4";
import { CursorPagination } from "@/components/common/cursor-pagination";
import ErrorComponent from "@/components/common/error-component";
import NoProjectState from "@/components/common/no-project-state";
import { RelativeTime } from "@/components/common/relative-time";
import { ResourceGrid } from "@/components/common/resource-grid";
import TablePageSkeleton from "@/components/common/table-page-skeleton";
import { MoveDeployment } from "@/components/deployments/move-deployment";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { PaginatedResponse } from "@/hooks/api/types";
import {
  type Deployment,
  deploymentsQueryOptions,
} from "@/hooks/api/use-deployments";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import { useCursorPagination } from "@/hooks/use-cursor-pagination";
import { DEPLOYMENT_MOVES, deploymentMove } from "@/lib/deployment-move";
import { DeploymentIcon } from "@/lib/icons";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

const DEFAULT_PAGE = 20;

const searchSchema = z.object({
  cursor: z.string().optional(),
  perPage: z.coerce.number().optional(),
});

export const Route = createFileRoute("/app/deployments/")({
  validateSearch: zodValidator(searchSchema),
  loaderDeps: ({ search }) => ({
    cursor: search.cursor,
    perPage: search.perPage,
  }),
  loader: async ({ context, deps }) => {
    const { queryClient, session } = context as AppRouteContext;
    const hasProject = !!session.user.activeProjectId;
    if (hasProject) {
      await queryClient.ensureQueryData(
        deploymentsQueryOptions({
          limit: deps.perPage ?? DEFAULT_PAGE,
          cursor: deps.cursor,
        })
      );
    }
    return { hasProject, session };
  },
  head: () => ({ meta: seo({ title: "Deployments" }) }),
  pendingComponent: TablePageSkeleton,
  errorComponent: ErrorComponent,
  component: DeploymentsPage,
});

function DeploymentStatus({ deployment }: { deployment: Deployment }) {
  if (deployment.status === "promoted") {
    return <StatusBadge label="Active" status="enabled" />;
  }
  if (deployment.status === "draft") {
    return <StatusBadge label="Draft" status="pending" />;
  }
  return <StatusBadge label="Ready" status="disabled" />;
}

function DeploymentsPage() {
  usePageEvent("deployments_viewed");
  const { hasProject, session } = Route.useLoaderData();
  const search = Route.useSearch();
  const navigate = Route.useNavigate();
  const pagination = useCursorPagination(search, navigate);
  const { permissions } = useProjectPermissions(session.user.activeProjectId);
  const [target, setTarget] = useState<Deployment | null>(null);
  const { data } = useQuery({
    ...deploymentsQueryOptions({
      limit: search.perPage ?? DEFAULT_PAGE,
      cursor: search.cursor,
    }),
    enabled: hasProject,
  }) as { data: PaginatedResponse<Deployment> | undefined };

  if (!hasProject) {
    return (
      <Shell>
        <h1 className="sr-only">Deployments</h1>
        <NoProjectState user={session.user} />
      </Shell>
    );
  }

  const rows = data?.data ?? [];
  const columns: AppColumnDef<Deployment>[] = [
    {
      id: "artifact",
      header: "Deployment",
      size: 340,
      cell: ({ row }) => (
        <div className="flex max-w-[420px] flex-col gap-0.5">
          <span
            className="truncate font-mono text-sm"
            title={row.original.artifact_uri}
          >
            {row.original.artifact_uri}
          </span>
          <span className="font-mono text-muted-foreground text-xs">
            {row.original.id}
          </span>
        </div>
      ),
    },
    {
      accessorKey: "environment",
      header: "Environment",
      size: 120,
      cell: ({ row }) => (
        <Badge size="xs" variant="outline">
          {row.original.environment}
        </Badge>
      ),
    },
    {
      accessorKey: "status",
      header: "Status",
      size: 110,
      cell: ({ row }) => <DeploymentStatus deployment={row.original} />,
    },
    {
      accessorKey: "runtime",
      header: "Runtime",
      size: 90,
      cell: ({ row }) => (
        <span className="font-mono text-xs">{row.original.runtime}</span>
      ),
    },
    {
      accessorKey: "created_at",
      header: "Created",
      size: 150,
      cell: ({ row }) => <RelativeTime value={row.original.created_at} />,
    },
    {
      id: "promoted_at",
      header: "Active since",
      size: 150,
      cell: ({ row }) =>
        row.original.promoted_at ? (
          <RelativeTime value={row.original.promoted_at} />
        ) : (
          "-"
        ),
    },
    {
      id: "move",
      header: "",
      size: 120,
      cell: ({ row }) => {
        const move = deploymentMove(row.original, rows);
        return move && permissions.canWriteDeployments ? (
          <Button onClick={() => setTarget(row.original)} variant="outline">
            {DEPLOYMENT_MOVES[move].label}
          </Button>
        ) : null;
      },
    },
  ];

  return (
    <Shell>
      <h1 className="sr-only">Deployments</h1>
      <p className="pb-2.5 text-muted-foreground text-sm">
        One deployment is active in each environment. Promote a newer one, or
        roll back to an older one.
      </p>
      <ResourceGrid
        columns={columns}
        empty={{
          icon: DeploymentIcon,
          title: "No deployments yet",
          description: "Deploy with the Strait CLI to see it here.",
        }}
        footer={
          <CursorPagination
            cursor={{
              pageSize: pagination.perPage,
              hasMore: data?.has_more ?? false,
              canGoBack: pagination.canGoBack,
              onNext: () => {
                if (data?.next_cursor) {
                  pagination.goNext(data.next_cursor);
                }
              },
              onPrev: pagination.goPrev,
              onPageSizeChange: pagination.setPerPage,
            }}
            rowCount={rows.length}
          />
        }
        label="Deployments"
        rows={rows}
      />
      <MoveDeployment
        deployment={target}
        move={target ? deploymentMove(target, rows) : undefined}
        onClose={() => setTarget(null)}
      />
    </Shell>
  );
}
