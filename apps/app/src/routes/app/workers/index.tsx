import { Shell } from "@setluca/ui/components/shell";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { zodValidator } from "@tanstack/zod-adapter";
import { useState } from "react";
import { z } from "zod/v4";
import ErrorComponent from "@/components/common/error-component";
import { ListFooter } from "@/components/common/list-footer";
import NoProjectState from "@/components/common/no-project-state";
import { Nothing } from "@/components/common/nothing";
import { PageHeading } from "@/components/common/page-heading";
import { RelativeTime } from "@/components/common/relative-time";
import { ResourceGrid } from "@/components/common/resource-grid";
import TablePageSkeleton from "@/components/common/table-page-skeleton";
import { createActionsColumn } from "@/components/tables/shared-columns";
import { DisconnectWorker } from "@/components/workers/disconnect-worker";
import { WorkerSigningSecret } from "@/components/workers/worker-signing-secret";
import { WorkerStatus } from "@/components/workers/worker-status";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { PaginatedResponse } from "@/hooks/api/types";
import { type Worker, workersQueryOptions } from "@/hooks/api/use-workers";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import { useCursorPagination } from "@/hooks/use-cursor-pagination";
import { WorkerIcon, XCircleIcon } from "@/lib/icons";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

const DEFAULT_PAGE = 20;

const searchSchema = z.object({
  cursor: z.string().optional(),
  perPage: z.coerce.number().optional(),
});

export const Route = createFileRoute("/app/workers/")({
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
        workersQueryOptions({
          limit: deps.perPage ?? DEFAULT_PAGE,
          cursor: deps.cursor,
        })
      );
    }
    return { hasProject, session };
  },
  head: () => ({ meta: seo({ title: "Workers" }) }),
  pendingComponent: TablePageSkeleton,
  errorComponent: ErrorComponent,
  component: WorkersPage,
});

const columns: AppColumnDef<Worker>[] = [
  {
    accessorKey: "hostname",
    header: "Worker",
    size: 280,
    cell: ({ row }) => (
      <div className="flex flex-col gap-0.5">
        <span className="font-medium">
          {row.original.hostname || row.original.id}
        </span>
        <span className="type-id break-all text-muted-foreground">
          {row.original.id}
        </span>
      </div>
    ),
  },
  {
    accessorKey: "status",
    header: "Status",
    size: 120,
    cell: ({ row }) => <WorkerStatus worker={row.original} />,
  },
  {
    accessorKey: "queue_name",
    header: "Queue",
    size: 140,
    cell: ({ row }) => (
      <span className="type-id">{row.original.queue_name}</span>
    ),
  },
  {
    accessorKey: "version",
    header: "Version",
    size: 110,
    cell: ({ row }) => (
      <span className="type-id">{row.original.version || <Nothing />}</span>
    ),
  },
  {
    accessorKey: "last_seen_at",
    header: "Last seen",
    cell: ({ row }) => <RelativeTime value={row.original.last_seen_at} />,
  },
  {
    accessorKey: "registered_at",
    header: "Connected",
    cell: ({ row }) => <RelativeTime value={row.original.registered_at} />,
  },
];

function WorkersPage() {
  usePageEvent("workers_viewed");
  const { hasProject, session } = Route.useLoaderData();
  const search = Route.useSearch();
  const navigate = Route.useNavigate();
  const pagination = useCursorPagination(search, navigate);
  const { permissions } = useProjectPermissions(session.user.activeProjectId);
  const [target, setTarget] = useState<Worker | null>(null);
  const { data } = useQuery({
    ...workersQueryOptions({
      limit: search.perPage ?? DEFAULT_PAGE,
      cursor: search.cursor,
    }),
    enabled: hasProject,
  }) as { data: PaginatedResponse<Worker> | undefined };

  if (!hasProject) {
    return (
      <Shell>
        <PageHeading
          description="A worker is a process of yours that connects to Strait and takes the runs of its queues."
          title="Workers"
        />
        <NoProjectState user={session.user} />
      </Shell>
    );
  }

  return (
    <Shell>
      <PageHeading
        description="A worker is a process of yours that connects to Strait and takes the runs of its queues."
        title="Workers"
      />
      <ResourceGrid
        columns={
          permissions.canWriteWorkers
            ? [
                ...columns,
                createActionsColumn<Worker>([
                  {
                    label: "Disconnect",
                    icon: XCircleIcon,
                    isAvailable: (worker) => worker.status !== "offline",
                    onClick: (row) => setTarget(row.original),
                    variant: "destructive",
                  },
                ]),
              ]
            : columns
        }
        empty={{
          icon: WorkerIcon,
          title: "No workers yet",
          docs: {
            label: "Run a private worker",
            path: "/guides/private-workers",
          },
          description:
            "Start a worker with @strait/ts and an API key to see it here.",
        }}
        footer={<ListFooter page={data} pagination={pagination} />}
        label="Workers"
        onRowClick={({ id }) =>
          navigate({ to: "/app/workers/$id", params: { id } })
        }
        rows={data?.data ?? []}
      />
      {permissions.canReadSecrets ? (
        <WorkerSigningSecret canChange={permissions.canWriteSecrets} />
      ) : null}
      <DisconnectWorker onClose={() => setTarget(null)} worker={target} />
    </Shell>
  );
}
