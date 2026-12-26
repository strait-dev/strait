import { Shell } from "@setluca/ui/components/shell";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { zodValidator } from "@tanstack/zod-adapter";
import { useState } from "react";
import { z } from "zod/v4";
import { ConfirmDelete } from "@/components/common/confirm-delete";
import ErrorComponent from "@/components/common/error-component";
import { ListFooter } from "@/components/common/list-footer";
import NoProjectState from "@/components/common/no-project-state";
import { Nothing } from "@/components/common/nothing";
import { PageHeading } from "@/components/common/page-heading";
import { RelativeTime } from "@/components/common/relative-time";
import { ResourceGrid } from "@/components/common/resource-grid";
import TablePageSkeleton from "@/components/common/table-page-skeleton";
import { CreateChannel } from "@/components/notifications/create-channel";
import { createActionsColumn } from "@/components/tables/shared-columns";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { PaginatedResponse } from "@/hooks/api/types";
import {
  channelsQueryOptions,
  type NotificationChannel,
  type NotificationDelivery,
  notificationDeliveriesQueryOptions,
  useDeleteChannel,
  useSetChannelEnabled,
} from "@/hooks/api/use-notification-channels";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import { useCursorPagination } from "@/hooks/use-cursor-pagination";
import {
  MailIcon,
  NotificationIcon,
  PauseActionIcon,
  PlayActionIcon,
  TrashIcon,
} from "@/lib/icons";
import { CHANNEL_TYPES, type ChannelType } from "@/lib/notification-channel";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

const DEFAULT_PAGE = 20;

const searchSchema = z.object({
  cursor: z.string().optional(),
  perPage: z.coerce.number().optional(),
});

export const Route = createFileRoute("/app/notifications/")({
  validateSearch: zodValidator(searchSchema),
  loaderDeps: ({ search }) => ({
    cursor: search.cursor,
    perPage: search.perPage,
  }),
  loader: async ({ context, deps }) => {
    const { queryClient, session } = context as AppRouteContext;
    const hasProject = !!session.user.activeProjectId;
    if (hasProject) {
      await Promise.all([
        queryClient.ensureQueryData(channelsQueryOptions()),
        queryClient.ensureQueryData(
          notificationDeliveriesQueryOptions({
            limit: deps.perPage ?? DEFAULT_PAGE,
            cursor: deps.cursor,
          })
        ),
      ]);
    }
    return { hasProject, session };
  },
  head: () => ({ meta: seo({ title: "Notifications" }) }),
  pendingComponent: TablePageSkeleton,
  errorComponent: ErrorComponent,
  component: NotificationsPage,
});

const channelColumns: AppColumnDef<NotificationChannel>[] = [
  { accessorKey: "name", header: "Name" },
  {
    accessorKey: "channel_type",
    header: "Sends to",
    cell: ({ row }) =>
      CHANNEL_TYPES[row.original.channel_type as ChannelType]?.label ??
      row.original.channel_type,
  },
  {
    id: "status",
    header: "Status",
    cell: ({ row }) => (
      <StatusBadge
        label={row.original.enabled ? "On" : "Off"}
        status={row.original.enabled ? "enabled" : "disabled"}
      />
    ),
  },
  {
    accessorKey: "created_at",
    header: "Created",
    cell: ({ row }) => <RelativeTime value={row.original.created_at} />,
  },
];

const DELIVERY_STATUS: Record<string, { label: string; status: string }> = {
  pending: { label: "Waiting", status: "queued" },
  processing: { label: "Sending", status: "running" },
  delivered: { label: "Delivered", status: "completed" },
  failed: { label: "Failed", status: "failed" },
};

function deliveryColumns(
  channelNames: Map<string, string>
): AppColumnDef<NotificationDelivery>[] {
  return [
    {
      accessorKey: "event_type",
      header: "Notification",
      size: 220,
      cell: ({ row }) => (
        <span className="type-id">{row.original.event_type}</span>
      ),
    },
    {
      accessorKey: "channel_id",
      header: "Channel",
      cell: ({ row }) =>
        channelNames.get(row.original.channel_id) ?? "Deleted channel",
    },
    {
      accessorKey: "status",
      header: "Status",
      cell: ({ row }) => (
        <StatusBadge
          {...(DELIVERY_STATUS[row.original.status] ?? {
            status: row.original.status,
          })}
        />
      ),
    },
    {
      id: "attempts",
      header: "Attempts",
      cell: ({ row }) =>
        `${row.original.attempts} of ${row.original.max_attempts}`,
    },
    {
      accessorKey: "last_error",
      header: "Last error",
      cell: ({ row }) => (
        <span
          className="line-clamp-1 text-muted-foreground text-xs"
          title={row.original.last_error}
        >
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
}

function NotificationsPage() {
  usePageEvent("notifications_viewed");
  const { hasProject, session } = Route.useLoaderData();
  const search = Route.useSearch();
  const navigate = Route.useNavigate();
  const pagination = useCursorPagination(search, navigate);
  const { permissions } = useProjectPermissions(session.user.activeProjectId);
  const setEnabled = useSetChannelEnabled();
  const deleteChannel = useDeleteChannel();
  const [target, setTarget] = useState<NotificationChannel | null>(null);
  const { data: channels } = useQuery({
    ...channelsQueryOptions(),
    enabled: hasProject,
  });
  const { data: deliveries } = useQuery({
    ...notificationDeliveriesQueryOptions({
      limit: search.perPage ?? DEFAULT_PAGE,
      cursor: search.cursor,
    }),
    enabled: hasProject,
  }) as { data: PaginatedResponse<NotificationDelivery> | undefined };

  if (!hasProject) {
    return (
      <Shell>
        <PageHeading
          description="Each channel gets every notification of this project: how runs ended, approvals and budgets."
          title="Notifications"
        />
        <NoProjectState user={session.user} />
      </Shell>
    );
  }

  const rows = channels?.data ?? [];
  return (
    <Shell>
      <PageHeading
        actions={permissions.canWriteNotifications ? <CreateChannel /> : null}
        description="Each channel gets every notification of this project: how runs ended, approvals and budgets."
        title="Notifications"
      />
      <ResourceGrid
        columns={
          permissions.canWriteNotifications
            ? [
                ...channelColumns,
                createActionsColumn<NotificationChannel>([
                  {
                    label: "Turn off",
                    icon: PauseActionIcon,
                    isAvailable: (channel) => channel.enabled,
                    onClick: (row) =>
                      setEnabled.mutate({
                        id: row.original.id,
                        enabled: false,
                      }),
                  },
                  {
                    label: "Turn on",
                    icon: PlayActionIcon,
                    isAvailable: (channel) => !channel.enabled,
                    onClick: (row) =>
                      setEnabled.mutate({ id: row.original.id, enabled: true }),
                  },
                  {
                    label: "Delete",
                    icon: TrashIcon,
                    onClick: (row) => setTarget(row.original),
                    variant: "destructive",
                  },
                ]),
              ]
            : channelColumns
        }
        empty={{
          icon: NotificationIcon,
          title: "No channels yet",
          docs: {
            label: "What a channel receives",
            path: "/concepts/notifications",
          },
          description:
            "Create one to hear from Strait in Slack, Discord, PagerDuty or email.",
        }}
        label="Channels"
        rows={rows}
      />

      <div className="flex flex-col gap-3 pt-4">
        <h2 className="type-section">Recent notifications</h2>
        <ResourceGrid
          columns={deliveryColumns(
            new Map(rows.map(({ id, name }) => [id, name]))
          )}
          empty={{
            icon: MailIcon,
            title: "Nothing sent yet",
            description: "What Strait sends to your channels goes here.",
          }}
          footer={<ListFooter page={deliveries} pagination={pagination} />}
          label="Recent notifications"
          rows={deliveries?.data ?? []}
        />
      </div>
      <ConfirmDelete
        description="Strait sends nothing more to it, and its past notifications leave this page."
        onClose={() => setTarget(null)}
        onConfirm={() => {
          if (target) {
            deleteChannel.mutate({ id: target.id });
          }
        }}
        open={!!target}
        title={`Delete ${target?.name ?? "channel"}?`}
      />
    </Shell>
  );
}
