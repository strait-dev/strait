import { Badge } from "@setluca/ui/components/badge";
import { Checkbox } from "@setluca/ui/components/checkbox";
import { Shell } from "@setluca/ui/components/shell";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { zodValidator } from "@tanstack/zod-adapter";
import { z } from "zod/v4";
import { CursorPagination } from "@/components/common/cursor-pagination";
import ErrorComponent from "@/components/common/error-component";
import NoProjectState from "@/components/common/no-project-state";
import { RelativeTime } from "@/components/common/relative-time";
import { ResourceGrid } from "@/components/common/resource-grid";
import TablePageSkeleton from "@/components/common/table-page-skeleton";
import { WorkflowStatus } from "@/components/workflows/workflow-status";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { PaginatedResponse } from "@/hooks/api/types";
import {
  type Workflow,
  workflowsQueryOptions,
} from "@/hooks/api/use-workflows";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import { useCursorPagination } from "@/hooks/use-cursor-pagination";
import { WorkflowIcon } from "@/lib/icons";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

const DEFAULT_PAGE = 20;

const searchSchema = z.object({
  archived: z.boolean().optional(),
  cursor: z.string().optional(),
  perPage: z.coerce.number().optional(),
});

export const Route = createFileRoute("/app/workflows/")({
  validateSearch: zodValidator(searchSchema),
  loaderDeps: ({ search }) => ({
    archived: search.archived,
    cursor: search.cursor,
    perPage: search.perPage,
  }),
  loader: async ({ context, deps }) => {
    const { queryClient, session } = context as AppRouteContext;
    const hasProject = !!session.user.activeProjectId;
    if (hasProject) {
      await queryClient.ensureQueryData(
        workflowsQueryOptions({
          limit: deps.perPage ?? DEFAULT_PAGE,
          cursor: deps.cursor,
          archived: deps.archived ?? false,
        })
      );
    }
    return { hasProject, session };
  },
  head: () => ({ meta: seo({ title: "Workflows" }) }),
  pendingComponent: TablePageSkeleton,
  errorComponent: ErrorComponent,
  component: WorkflowsPage,
});

const columns: AppColumnDef<Workflow>[] = [
  {
    accessorKey: "slug",
    header: "Name",
    cell: ({ row }) => {
      const { current_version: version, slug } = row.original;
      return (
        <div className="flex flex-col gap-0.5">
          <span className="font-medium">{version?.name || slug}</span>
          <span className="font-mono text-muted-foreground text-xs">
            {slug}
          </span>
        </div>
      );
    },
  },
  {
    id: "status",
    header: "Status",
    cell: ({ row }) => <WorkflowStatus workflow={row.original} />,
  },
  {
    id: "version",
    header: "Code version",
    cell: ({ row }) => (
      <Badge mono size="xs" variant="secondary-light">
        {row.original.current_version?.code_version ?? "-"}
      </Badge>
    ),
  },
  {
    id: "mode",
    header: "Runs on",
    cell: ({ row }) =>
      row.original.current_version?.mode === "worker" ? "Worker" : "HTTP",
  },
  {
    accessorKey: "updated_at",
    header: "Last updated",
    cell: ({ row }) => <RelativeTime value={row.original.updated_at} />,
  },
];

function WorkflowsPage() {
  usePageEvent("workflows_list_viewed");
  const { hasProject, session } = Route.useLoaderData();
  const search = Route.useSearch();
  const navigate = Route.useNavigate();
  const pagination = useCursorPagination(search, navigate);
  const archived = search.archived ?? false;
  const { data } = useQuery({
    ...workflowsQueryOptions({
      limit: search.perPage ?? DEFAULT_PAGE,
      cursor: search.cursor,
      archived,
    }),
    enabled: hasProject,
  }) as { data: PaginatedResponse<Workflow> | undefined };

  if (!hasProject) {
    return (
      <Shell>
        <h1 className="sr-only">Workflows</h1>
        <NoProjectState user={session.user} />
      </Shell>
    );
  }

  const rows = data?.data ?? [];
  return (
    <Shell>
      <h1 className="sr-only">Workflows</h1>
      <div className="flex flex-wrap items-center justify-between gap-3 pb-2.5">
        <p className="text-muted-foreground text-sm">
          A workflow is a function in your code. It shows up here when you
          deploy it.
        </p>
        <label className="flex items-center gap-2 text-sm" htmlFor="archived">
          <Checkbox
            checked={archived}
            id="archived"
            onCheckedChange={(checked) =>
              navigate({
                search: (prev) => ({
                  ...prev,
                  archived: checked || undefined,
                  cursor: undefined,
                }),
              })
            }
          />
          Archived
        </label>
      </div>
      <ResourceGrid
        columns={columns}
        empty={
          archived
            ? {
                icon: WorkflowIcon,
                title: "No archived workflows",
                description: "A workflow that you archive goes here.",
              }
            : {
                icon: WorkflowIcon,
                title: "No workflows yet",
                description:
                  "Write one with @strait/ts and deploy it to see it here.",
              }
        }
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
        label="Workflows"
        onRowClick={({ id }) =>
          navigate({ to: "/app/workflows/$id", params: { id } })
        }
        rows={rows}
      />
    </Shell>
  );
}
