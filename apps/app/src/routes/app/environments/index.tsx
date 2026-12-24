import { Shell } from "@setluca/ui/components/shell";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import ErrorComponent from "@/components/common/error-component";
import NoProjectState from "@/components/common/no-project-state";
import { PageHeading } from "@/components/common/page-heading";
import { RelativeTime } from "@/components/common/relative-time";
import { ResourceGrid } from "@/components/common/resource-grid";
import TablePageSkeleton from "@/components/common/table-page-skeleton";
import { CreateEnvironment } from "@/components/environments/create-environment";
import { EnvironmentStatus } from "@/components/environments/environment-status";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { PaginatedResponse } from "@/hooks/api/types";
import {
  type Environment,
  environmentsQueryOptions,
} from "@/hooks/api/use-environments";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import { GlobeIcon } from "@/lib/icons";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

export const Route = createFileRoute("/app/environments/")({
  loader: async ({ context }) => {
    const { queryClient, session } = context as AppRouteContext;
    const hasProject = !!session.user.activeProjectId;
    if (hasProject) {
      await queryClient.ensureQueryData(environmentsQueryOptions());
    }
    return { hasProject, session };
  },
  head: () => ({ meta: seo({ title: "Environments" }) }),
  pendingComponent: TablePageSkeleton,
  errorComponent: ErrorComponent,
  component: EnvironmentsPage,
});

function EnvironmentsPage() {
  usePageEvent("environments_viewed");
  const { hasProject, session } = Route.useLoaderData();
  const navigate = Route.useNavigate();
  const { permissions } = useProjectPermissions(session.user.activeProjectId);
  const { data } = useQuery({
    ...environmentsQueryOptions(),
    enabled: hasProject,
  }) as { data: PaginatedResponse<Environment> | undefined };

  if (!hasProject) {
    return (
      <Shell>
        <PageHeading
          description="Run the same job against staging and production, each with its own endpoint and secrets."
          title="Environments"
        />
        <NoProjectState user={session.user} />
      </Shell>
    );
  }

  const rows = data?.data ?? [];
  const names = new Map(rows.map(({ id, name }) => [id, name]));
  const columns: AppColumnDef<Environment>[] = [
    {
      accessorKey: "name",
      header: "Name",
      cell: ({ row }) => (
        <div className="flex flex-col gap-0.5">
          <span className="font-medium">{row.original.name}</span>
          <span className="type-id text-muted-foreground">
            {row.original.slug}
          </span>
        </div>
      ),
    },
    {
      id: "status",
      header: "Status",
      cell: ({ row }) => <EnvironmentStatus environment={row.original} />,
    },
    {
      id: "parent",
      header: "Takes variables from",
      cell: ({ row }) => names.get(row.original.parent_id ?? "") ?? "-",
    },
    {
      accessorKey: "created_at",
      header: "Created",
      cell: ({ row }) => <RelativeTime value={row.original.created_at} />,
    },
  ];

  return (
    <Shell>
      <PageHeading
        actions={
          permissions.canWriteEnvironments ? (
            <CreateEnvironment environments={rows} />
          ) : null
        }
        description="Run the same job against staging and production, each with its own endpoint and secrets."
        title="Environments"
      />
      <ResourceGrid
        columns={columns}
        empty={{
          icon: GlobeIcon,
          title: "No environments yet",
          docs: {
            label: "How environments work",
            path: "/concepts/environments",
          },
          description: "Create one to keep its endpoint and its secrets apart.",
        }}
        label="Environments"
        onRowClick={({ id }) =>
          navigate({ to: "/app/environments/$id", params: { id } })
        }
        rows={rows}
      />
      {data?.has_more ? (
        <p className="pt-3 text-muted-foreground text-sm">
          Only the newest {rows.length} are shown.
        </p>
      ) : null}
    </Shell>
  );
}
