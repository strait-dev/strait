import { Button } from "@setluca/ui/components/button";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import {
  DescriptionDetails,
  DescriptionList,
  DescriptionTerm,
} from "@setluca/ui/components/description-list";
import { Shell } from "@setluca/ui/components/shell";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { useQuery, useSuspenseQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { zodValidator } from "@tanstack/zod-adapter";
import { useState } from "react";
import { z } from "zod/v4";
import DetailPageSkeleton from "@/components/common/detail-page-skeleton";
import EntityNotFound from "@/components/common/entity-not-found";
import ErrorComponent from "@/components/common/error-component";
import { ListFooter } from "@/components/common/list-footer";
import { RelativeTime } from "@/components/common/relative-time";
import { ResourceGrid } from "@/components/common/resource-grid";
import { RunLink } from "@/components/runs/run-target";
import { DisconnectWorker } from "@/components/workers/disconnect-worker";
import { WorkerStatus } from "@/components/workers/worker-status";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { PaginatedResponse } from "@/hooks/api/types";
import {
  type Worker,
  type WorkerTask,
  workerQueryOptions,
  workerTasksQueryOptions,
} from "@/hooks/api/use-workers";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import { useCursorPagination } from "@/hooks/use-cursor-pagination";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { formatDuration } from "@/lib/format";
import { PlayActionIcon } from "@/lib/icons";
import { loadOrNotFound } from "@/lib/missing-entity";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

const DEFAULT_PAGE = 20;

const searchSchema = z.object({
  cursor: z.string().optional(),
  perPage: z.coerce.number().optional(),
});

export const Route = createFileRoute("/app/workers/$id")({
  validateSearch: zodValidator(searchSchema),
  loader: async ({ context, params }) => {
    const { queryClient, session } = context as AppRouteContext;
    await loadOrNotFound(() =>
      queryClient.ensureQueryData(workerQueryOptions(params.id))
    );
    return { session };
  },
  head: () => ({ meta: seo({ title: "Worker" }) }),
  pendingComponent: DetailPageSkeleton,
  errorComponent: ErrorComponent,
  notFoundComponent: () => (
    <Shell>
      <EntityNotFound backTo="/app/workers" entity="Worker" />
    </Shell>
  ),
  component: WorkerDetailPage,
});

/** What a task is called on this page, with the look of the run it stands for. */
const TASK_STATUS: Record<string, { label: string; status: string }> = {
  assigned: { label: "Sent", status: "queued" },
  accepted: { label: "Running", status: "running" },
  result_received: { label: "Saving", status: "running" },
  finalizing: { label: "Saving", status: "running" },
  completed: { label: "Completed", status: "completed" },
  failed: { label: "Failed", status: "failed" },
};

const columns: AppColumnDef<WorkerTask>[] = [
  {
    accessorKey: "run_id",
    header: "Run",
    cell: ({ row }) => <RunLink id={row.original.run_id} />,
  },
  {
    accessorKey: "status",
    header: "Status",
    cell: ({ row }) => (
      <StatusBadge
        {...(TASK_STATUS[row.original.status] ?? {
          status: row.original.status,
        })}
      />
    ),
  },
  { accessorKey: "attempt", header: "Attempt" },
  {
    accessorKey: "assigned_at",
    header: "Sent",
    cell: ({ row }) => <RelativeTime value={row.original.assigned_at} />,
  },
  {
    id: "took",
    header: "Took",
    cell: ({ row }) => (
      <span className="font-mono text-xs">
        {row.original.finished_at
          ? formatDuration(row.original.assigned_at, row.original.finished_at)
          : "-"}
      </span>
    ),
  },
];

function WorkerDetailPage() {
  const { id } = Route.useParams();
  const { session } = Route.useLoaderData();
  const search = Route.useSearch();
  const navigate = Route.useNavigate();
  usePageEvent("worker_detail_viewed");
  const isHydrated = useIsHydrated();
  const pagination = useCursorPagination(search, navigate);
  const { permissions } = useProjectPermissions(session.user.activeProjectId);
  const [target, setTarget] = useState<Worker | null>(null);
  const { data: worker } = useSuspenseQuery(workerQueryOptions(id)) as {
    data: Worker;
  };
  const { data: tasks } = useQuery(
    workerTasksQueryOptions(id, {
      limit: search.perPage ?? DEFAULT_PAGE,
      cursor: search.cursor,
    })
  ) as { data: PaginatedResponse<WorkerTask> | undefined };

  return (
    <Shell>
      <div className="flex flex-col gap-3 pt-4 pb-4 sm:flex-row sm:items-start sm:justify-between">
        <div className="flex min-w-0 flex-col gap-1.5">
          <div className="flex items-center gap-3">
            <h1 className="break-all text-h4">
              {worker.hostname || worker.id}
            </h1>
            <WorkerStatus worker={worker} />
          </div>
          <p className="break-all font-mono text-muted-foreground text-sm">
            {worker.id}
          </p>
        </div>
        {permissions.canWriteWorkers && worker.status !== "offline" ? (
          <Button
            className="self-start"
            disabled={!isHydrated}
            onClick={() => setTarget(worker)}
            variant="outline"
          >
            Disconnect
          </Button>
        ) : null}
      </div>

      <div className="space-y-6">
        <Card>
          <CardHeader className="pb-3">
            <CardTitle>Connection</CardTitle>
          </CardHeader>
          <CardContent>
            <DescriptionList orientation="horizontal" size="sm">
              <DescriptionTerm>Queue</DescriptionTerm>
              <DescriptionDetails className="font-mono">
                {worker.queue_name}
              </DescriptionDetails>
              <DescriptionTerm>Version</DescriptionTerm>
              <DescriptionDetails className="font-mono">
                {worker.version || "-"}
              </DescriptionDetails>
              <DescriptionTerm>Protocol</DescriptionTerm>
              <DescriptionDetails className="font-mono">
                {worker.protocol_version || "-"}
              </DescriptionDetails>
              <DescriptionTerm>Connected</DescriptionTerm>
              <DescriptionDetails>
                <RelativeTime value={worker.registered_at} />
              </DescriptionDetails>
              <DescriptionTerm>Last seen</DescriptionTerm>
              <DescriptionDetails>
                <RelativeTime value={worker.last_seen_at} />
              </DescriptionDetails>
            </DescriptionList>
          </CardContent>
        </Card>

        <div>
          <h2 className="pb-3 font-medium">Runs it was sent</h2>
          <ResourceGrid
            columns={columns}
            empty={{
              icon: PlayActionIcon,
              title: "No runs yet",
              description: "A run that Strait sends to this worker goes here.",
            }}
            footer={<ListFooter page={tasks} pagination={pagination} />}
            label="Runs of the worker"
            rows={tasks?.data ?? []}
          />
        </div>
      </div>
      <DisconnectWorker onClose={() => setTarget(null)} worker={target} />
    </Shell>
  );
}
