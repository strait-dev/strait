import { Shell } from "@setluca/ui/components/shell";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { useState } from "react";
import { ConfirmDelete } from "@/components/common/confirm-delete";
import ErrorComponent from "@/components/common/error-component";
import InlineError from "@/components/common/inline-error";
import NoProjectState from "@/components/common/no-project-state";
import { Nothing } from "@/components/common/nothing";
import { PageHeading } from "@/components/common/page-heading";
import { RelativeTime } from "@/components/common/relative-time";
import { ResourceGrid } from "@/components/common/resource-grid";
import TablePageSkeleton from "@/components/common/table-page-skeleton";
import { LogDrainFormDialog } from "@/components/log-drains/log-drain-form-dialog";
import { DRAIN_TYPE_LABELS } from "@/components/log-drains/log-drain-input";
import { createActionsColumn } from "@/components/tables/shared-columns";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { LogDrain } from "@/hooks/api/types";
import {
  logDrainsQueryOptions,
  useDeleteLogDrain,
  useSetLogDrainEnabled,
} from "@/hooks/api/use-log-drains";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import { capitalize } from "@/lib/format";
import {
  FileTextIcon,
  PauseActionIcon,
  PlayActionIcon,
  TrashIcon,
} from "@/lib/icons";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

export const Route = createFileRoute("/app/log-drains/")({
  loader: ({ context }) => {
    const { session } = context as AppRouteContext;
    return { hasProject: !!session.user.activeProjectId, session };
  },
  head: () => ({ meta: seo({ title: "Log drains" }) }),
  pendingComponent: TablePageSkeleton,
  errorComponent: ErrorComponent,
  component: LogDrainsPage,
});

const DRAIN_STATUS = {
  active: "enabled",
  failing: "failed",
  stopped: "failed",
  disabled: "disabled",
} as const satisfies Record<LogDrain["status"], string>;

const columns: AppColumnDef<LogDrain>[] = [
  { accessorKey: "name", header: "Name" },
  {
    accessorKey: "drain_type",
    header: "Sends to",
    cell: ({ row }) =>
      DRAIN_TYPE_LABELS[
        row.original.drain_type as keyof typeof DRAIN_TYPE_LABELS
      ] ?? row.original.drain_type,
  },
  {
    accessorKey: "endpoint_url",
    header: "Endpoint",
    cell: ({ row }) => (
      <span className="type-id">{row.original.endpoint_url}</span>
    ),
  },
  {
    accessorKey: "status",
    header: "Status",
    cell: ({ row }) => (
      <StatusBadge
        label={capitalize(row.original.status)}
        status={DRAIN_STATUS[row.original.status]}
      />
    ),
  },
  {
    accessorKey: "last_error",
    header: "Last error",
    cell: ({ row }) => (
      <span className="line-clamp-1 text-muted-foreground text-xs">
        {row.original.last_error || <Nothing />}
      </span>
    ),
  },
  {
    accessorKey: "created_at",
    header: "Created",
    cell: ({ row }) => <RelativeTime value={row.original.created_at} />,
  },
];

function LogDrainsPage() {
  usePageEvent("log_drains_viewed");
  const { hasProject, session } = Route.useLoaderData();
  const { isSuccess, permissions } = useProjectPermissions(
    session.user.activeProjectId
  );
  return (
    <Shell>
      <PageHeading
        actions={
          hasProject && permissions.canWriteLogDrains ? (
            <LogDrainFormDialog />
          ) : null
        }
        description="Send the logs of your runs to another service."
        title="Log drains"
      />
      {hasProject ? null : <NoProjectState user={session.user} />}
      {hasProject && permissions.canWriteLogDrains ? <LogDrains /> : null}
      {hasProject && isSuccess && !permissions.canWriteLogDrains ? (
        <p className="text-muted-foreground text-sm">
          Your role does not let you manage log drains. Ask an admin of the
          project.
        </p>
      ) : null}
    </Shell>
  );
}

function LogDrains() {
  const { data, isError, refetch } = useQuery({
    ...logDrainsQueryOptions(),
    throwOnError: false,
  });
  const setEnabled = useSetLogDrainEnabled();
  const deleteDrain = useDeleteLogDrain();
  const [deleteTarget, setDeleteTarget] = useState<LogDrain | null>(null);

  return (
    <>
      {isError ? (
        <InlineError
          message="Unable to load the log drains. Try again."
          onRetry={() => refetch()}
        />
      ) : (
        <ResourceGrid
          columns={[
            ...columns,
            createActionsColumn<LogDrain>([
              {
                label: "Turn off",
                icon: PauseActionIcon,
                isAvailable: (drain) => drain.enabled,
                onClick: (row) =>
                  setEnabled.mutate({ id: row.original.id, enabled: false }),
              },
              {
                label: "Turn on",
                icon: PlayActionIcon,
                isAvailable: (drain) =>
                  !drain.enabled || drain.status === "stopped",
                onClick: (row) =>
                  setEnabled.mutate({ id: row.original.id, enabled: true }),
              },
              {
                label: "Delete",
                icon: TrashIcon,
                onClick: (row) => setDeleteTarget(row.original),
                variant: "destructive",
              },
            ]),
          ]}
          empty={{
            icon: FileTextIcon,
            title: "No log drains yet",
            docs: {
              label: "What a log drain sends",
              path: "/concepts/log-drains",
            },
            description:
              "Create one to keep the logs of your runs in your own tools.",
          }}
          label="Log drains"
          rows={data?.data ?? []}
        />
      )}
      <ConfirmDelete
        description="Strait stops sending logs to this address. Logs it already sent stay there."
        onClose={() => setDeleteTarget(null)}
        onConfirm={() => {
          if (deleteTarget) {
            deleteDrain.mutate({ id: deleteTarget.id });
          }
        }}
        open={!!deleteTarget}
        title={`Delete ${deleteTarget?.name ?? "log drain"}?`}
      />
    </>
  );
}
