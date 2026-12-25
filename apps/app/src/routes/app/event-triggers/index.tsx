import { Shell } from "@setluca/ui/components/shell";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { useState } from "react";
import { ConfirmDelete } from "@/components/common/confirm-delete";
import ErrorComponent from "@/components/common/error-component";
import NoProjectState from "@/components/common/no-project-state";
import { PageHeading } from "@/components/common/page-heading";
import { RelativeTime } from "@/components/common/relative-time";
import { ResourceGrid } from "@/components/common/resource-grid";
import TablePageSkeleton from "@/components/common/table-page-skeleton";
import { EventTriggerFormDialog } from "@/components/events/event-trigger-form-dialog";
import { RunTargetLink } from "@/components/runs/run-target";
import { createActionsColumn } from "@/components/tables/shared-columns";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type {
  EventSource,
  EventTrigger,
  PaginatedResponse,
} from "@/hooks/api/types";
import {
  eventSourcesQueryOptions,
  eventTriggersQueryOptions,
  useDeleteEventTrigger,
  useSetEventTriggerEnabled,
} from "@/hooks/api/use-event-triggers";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import {
  PauseActionIcon,
  PlayActionIcon,
  TrashIcon,
  ZapIcon,
} from "@/lib/icons";
import { triggerableKinds } from "@/lib/resource-permissions";
import { seo } from "@/lib/seo";
import { RUN_KIND_LABELS } from "@/lib/status";
import type { AppRouteContext } from "@/routes/app/layout";

export const Route = createFileRoute("/app/event-triggers/")({
  loader: async ({ context }) => {
    const { session } = context as AppRouteContext;
    const hasProject = !!session.user.activeProjectId;
    if (hasProject) {
      await Promise.all([
        context.queryClient.ensureQueryData(eventTriggersQueryOptions()),
        context.queryClient.ensureQueryData(eventSourcesQueryOptions()),
      ]);
    }
    return { hasProject, session };
  },
  head: () => ({ meta: seo({ title: "Event triggers" }) }),
  pendingComponent: TablePageSkeleton,
  errorComponent: ErrorComponent,
  component: EventTriggersPage,
});

function EventTriggersPage() {
  usePageEvent("event_triggers_viewed");
  const { hasProject, session } = Route.useLoaderData();
  const { data: triggerPage } = useQuery({
    ...eventTriggersQueryOptions(),
    enabled: hasProject,
  }) as { data: PaginatedResponse<EventTrigger> | undefined };
  const { data: sourcePage } = useQuery({
    ...eventSourcesQueryOptions(),
    enabled: hasProject,
  }) as { data: PaginatedResponse<EventSource> | undefined };
  const { permissions } = useProjectPermissions(session.user.activeProjectId);
  const setEnabled = useSetEventTriggerEnabled();
  const deleteTrigger = useDeleteEventTrigger();
  const [deleteTarget, setDeleteTarget] = useState<EventTrigger | null>(null);

  if (!hasProject) {
    return (
      <Shell>
        <PageHeading
          description="An event trigger starts a run for each event of a source."
          title="Event triggers"
        />
        <NoProjectState user={session.user} />
      </Shell>
    );
  }

  const sources = sourcePage?.data ?? [];
  const kinds = triggerableKinds(permissions);
  const canWrite = permissions.canWriteEvents;
  const mayStart = (trigger: EventTrigger) =>
    kinds.includes(trigger.target.kind);

  const columns: AppColumnDef<EventTrigger>[] = [
    {
      id: "source",
      header: "Event source",
      cell: ({ row }) =>
        sources.find(({ id }) => id === row.original.event_source_id)?.name ??
        row.original.event_source_id,
    },
    {
      id: "kind",
      header: "Starts a",
      cell: ({ row }) => RUN_KIND_LABELS[row.original.target.kind],
    },
    {
      id: "target",
      header: "Target",
      cell: ({ row }) => (
        <RunTargetLink
          run={{
            target: row.original.target,
          }}
        />
      ),
    },
    {
      id: "filter",
      header: "Filter",
      cell: ({ row }) => (
        <span className="type-id line-clamp-1 max-w-[300px]">
          {row.original.filter
            ? JSON.stringify(row.original.filter)
            : "Every event"}
        </span>
      ),
    },
    {
      accessorKey: "enabled",
      header: "Status",
      cell: ({ row }) => (
        <StatusBadge status={row.original.enabled ? "enabled" : "disabled"} />
      ),
    },
    {
      accessorKey: "created_at",
      header: "Created",
      cell: ({ row }) => <RelativeTime value={row.original.created_at} />,
    },
    createActionsColumn<EventTrigger>([
      {
        label: "Turn off",
        hidden: !canWrite,
        icon: PauseActionIcon,
        isAvailable: (trigger) => trigger.enabled && mayStart(trigger),
        onClick: (row) =>
          setEnabled.mutate({ id: row.original.id, enabled: false }),
      },
      {
        label: "Turn on",
        hidden: !canWrite,
        icon: PlayActionIcon,
        isAvailable: (trigger) => !trigger.enabled && mayStart(trigger),
        onClick: (row) =>
          setEnabled.mutate({ id: row.original.id, enabled: true }),
      },
      {
        label: "Delete",
        hidden: !canWrite,
        icon: TrashIcon,
        onClick: (row) => setDeleteTarget(row.original),
        variant: "destructive",
      },
    ]),
  ];

  return (
    <Shell>
      <PageHeading
        actions={
          canWrite && kinds.length > 0 ? (
            <EventTriggerFormDialog kinds={kinds} sources={sources} />
          ) : null
        }
        description="An event trigger starts a run for each event of a source."
        title="Event triggers"
      />
      <ResourceGrid
        columns={columns}
        empty={{
          icon: ZapIcon,
          title: "No event triggers yet",
          docs: {
            label: "How event triggers work",
            path: "/concepts/event-triggers",
          },
          description:
            "Create one to start a job, a pipeline or a workflow when an event comes in.",
        }}
        label="Event triggers"
        rows={triggerPage?.data ?? []}
      />
      <ConfirmDelete
        description="Events of this source no longer start the target. Runs that it started stay."
        onClose={() => setDeleteTarget(null)}
        onConfirm={() => {
          if (deleteTarget) {
            deleteTrigger.mutate({ id: deleteTarget.id });
          }
        }}
        open={!!deleteTarget}
        title="Delete event trigger?"
      />
    </Shell>
  );
}
