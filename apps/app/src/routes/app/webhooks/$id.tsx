import { HugeiconsIcon } from "@hugeicons/react";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
  AlertDialogTrigger,
} from "@setluca/ui/components/alert-dialog";
import { Badge } from "@setluca/ui/components/badge";
import { Button } from "@setluca/ui/components/button";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import { ConfigRow } from "@setluca/ui/components/config-row";
import {
  DataGrid,
  DataGridContainer,
  DataGridPagination,
  DataGridScrollArea,
  DataGridTable,
} from "@setluca/ui/components/data-grid";
import { Shell } from "@setluca/ui/components/shell";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import {
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "@setluca/ui/components/tabs";
import { useQuery, useSuspenseQuery } from "@tanstack/react-query";
import { createFileRoute, useNavigate } from "@tanstack/react-router";
import { useState } from "react";
import DetailPageSkeleton from "@/components/common/detail-page-skeleton";
import EntityNotFound from "@/components/common/entity-not-found";
import ErrorComponent from "@/components/common/error-component";
import { PageHeading } from "@/components/common/page-heading";
import { PlainValue } from "@/components/common/plain-value";
import { RelativeTime } from "@/components/common/relative-time";
import { RESOURCE_TABLE_CLASS_NAMES } from "@/components/tables/resource-table";
import { createActionsColumn } from "@/components/tables/shared-columns";
import { TableEmpty } from "@/components/tables/table-empty";
import { WebhookRunsCard } from "@/components/webhooks/webhook-runs";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { WebhookDelivery, WebhookSubscription } from "@/hooks/api/types";
import {
  useDeleteWebhook,
  useReplayDelivery,
  useTestWebhook,
  useUpdateWebhook,
  webhookDeliveriesQueryOptions,
  webhookQueryOptions,
} from "@/hooks/api/use-webhooks";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import {
  type AppColumnDef,
  useAppReactTable,
} from "@/hooks/use-app-react-table";
import { useHydratedTableData } from "@/hooks/use-hydrated-table-data";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import {
  ClockIcon,
  GlobeIcon,
  PlayActionIcon,
  RefreshIcon,
  TrashIcon,
  WebhookIcon,
} from "@/lib/icons";
import { loadEntityOrNotFound } from "@/lib/missing-entity";
import { idParams } from "@/lib/public-id";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

export const Route = createFileRoute("/app/webhooks/$id")({
  params: idParams("whsub"),
  loader: async ({ context, params }) => {
    const { session } = context as AppRouteContext;
    await loadEntityOrNotFound("whsub", params.id, () =>
      context.queryClient.ensureQueryData(webhookQueryOptions(params.id))
    );
    return { session };
  },
  head: () => ({ meta: seo({ title: "Webhook" }) }),
  pendingComponent: DetailPageSkeleton,
  errorComponent: ErrorComponent,
  notFoundComponent: () => (
    <Shell>
      <EntityNotFound backTo="/app/webhooks" entity="Webhook" />
    </Shell>
  ),
  component: WebhookDetailPage,
});

const deliveryColumns: AppColumnDef<WebhookDelivery>[] = [
  {
    accessorKey: "status",
    header: "Status",
    cell: ({ row }: { row: { original: WebhookDelivery } }) => {
      let mapped: "canceled" | "completed" | "failed" | "pending" = "pending";
      if (row.original.status === "delivered") {
        mapped = "completed";
      } else if (
        row.original.status === "failed" ||
        row.original.status === "dead"
      ) {
        mapped = "failed";
      } else if (row.original.status === "canceled") {
        mapped = "canceled";
      }
      return <StatusBadge status={mapped} />;
    },
  },
  {
    accessorKey: "last_status_code",
    header: "HTTP status",
    cell: ({ row }: { row: { original: WebhookDelivery } }) => (
      <Badge className="font-mono" variant="secondary-light">
        {row.original.last_status_code ?? "-"}
      </Badge>
    ),
  },
  {
    accessorKey: "attempts",
    header: "Attempts",
    cell: ({ row }: { row: { original: WebhookDelivery } }) => (
      <Badge className="font-mono" variant="secondary-light">
        {row.original.attempts}/{row.original.max_attempts}
      </Badge>
    ),
  },
  {
    accessorKey: "last_error",
    header: "Error",
    cell: ({ row }: { row: { original: WebhookDelivery } }) => (
      <span className="max-w-[300px] truncate text-muted-foreground text-xs">
        {row.original.last_error || "-"}
      </span>
    ),
  },
  {
    accessorKey: "created_at",
    header: "Created",
    cell: ({ row }: { row: { original: WebhookDelivery } }) => (
      <RelativeTime value={row.original.created_at} />
    ),
  },
];

function WebhookActions({ webhook }: { webhook: WebhookSubscription }) {
  const navigate = useNavigate();
  const isHydrated = useIsHydrated();
  const deleteWebhook = useDeleteWebhook();
  const testWebhook = useTestWebhook();
  const updateWebhook = useUpdateWebhook();
  const { id } = webhook;

  return (
    <>
      <Button
        disabled={!isHydrated || updateWebhook.isPending}
        onClick={() => updateWebhook.mutate({ id, enabled: !webhook.enabled })}
        variant="outline"
      >
        {webhook.enabled ? "Turn off" : "Turn on"}
      </Button>
      <Button
        disabled={!isHydrated || testWebhook.isPending}
        onClick={() => testWebhook.mutate(webhook.id)}
        variant="outline"
      >
        <HugeiconsIcon className="size-4" icon={PlayActionIcon} />
        Send test
      </Button>
      <AlertDialog>
        <AlertDialogTrigger
          render={
            <Button
              disabled={!isHydrated || deleteWebhook.isPending}
              variant="destructive"
            />
          }
        >
          <HugeiconsIcon className="size-4" icon={TrashIcon} />
          Delete
        </AlertDialogTrigger>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Delete webhook?</AlertDialogTitle>
            <AlertDialogDescription>
              This will permanently delete this webhook subscription. Deliveries
              in progress will not be affected.
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>Cancel</AlertDialogCancel>
            <AlertDialogAction
              disabled={deleteWebhook.isPending}
              onClick={() => {
                deleteWebhook.mutate(webhook.id, {
                  onSuccess: () => {
                    navigate({ to: "/app/webhooks" });
                  },
                });
              }}
              variant="destructive"
            >
              Delete
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </>
  );
}

function WebhookDetailPage() {
  const { id } = Route.useParams();
  const { session } = Route.useLoaderData();
  usePageEvent("webhook_detail_viewed", { webhook_id: id });

  const { data: webhook } = useSuspenseQuery(webhookQueryOptions(id));
  const [activeTab, setActiveTab] = useState("settings");
  const {
    data: deliveriesData,
    isError: deliveriesError,
    isLoading: deliveriesLoading,
  } = useQuery({
    ...webhookDeliveriesQueryOptions(id),
    enabled: activeTab === "deliveries",
    throwOnError: false,
  });

  const replayDelivery = useReplayDelivery();
  const { permissions } = useProjectPermissions(session.user.activeProjectId);

  const deliveries = deliveriesData?.data ?? [];
  const tableData = useHydratedTableData(deliveries);

  const table = useAppReactTable({
    data: tableData.data,
    columns: permissions.canWriteWebhooks
      ? [
          ...deliveryColumns,
          createActionsColumn<WebhookDelivery>([
            {
              label: "Send again",
              icon: RefreshIcon,
              isAvailable: ({ status }) =>
                status === "failed" || status === "dead",
              onClick: (row) => replayDelivery.mutate(row.original.id),
            },
          ]),
        ]
      : deliveryColumns,
    getRowId: (row) => row.id,
  });

  if (!webhook) {
    return <EntityNotFound entity="webhook" />;
  }

  return (
    <Shell>
      <PageHeading
        actions={
          permissions.canWriteWebhooks ? (
            <WebhookActions webhook={webhook} />
          ) : null
        }
        badge={
          <StatusBadge
            showDot
            status={webhook.enabled ? "enabled" : "disabled"}
          />
        }
        description={
          <span className="break-all font-mono">{webhook.webhook_url}</span>
        }
        title="Webhook"
      />

      <Tabs onValueChange={setActiveTab} value={activeTab}>
        <TabsList>
          <TabsTrigger value="deliveries">Deliveries</TabsTrigger>
          <TabsTrigger value="settings">Settings</TabsTrigger>
        </TabsList>

        <TabsContent className="mt-6" value="deliveries">
          {deliveriesError ? (
            <TableEmpty
              description="Webhook deliveries are unavailable right now."
              icon={WebhookIcon}
              title="Deliveries unavailable"
            />
          ) : (
            <DataGrid
              emptyMessage={
                <TableEmpty
                  description={
                    deliveriesLoading
                      ? "Loading deliveries…"
                      : "No deliveries have been sent to this webhook yet."
                  }
                  icon={WebhookIcon}
                  title={
                    deliveriesLoading ? "Loading deliveries" : "No deliveries"
                  }
                />
              }
              loading={deliveriesLoading || tableData.isLoading}
              recordCount={tableData.isHydrated ? deliveries.length : 0}
              table={table}
              tableClassNames={RESOURCE_TABLE_CLASS_NAMES}
            >
              <DataGridContainer>
                <DataGridScrollArea>
                  <DataGridTable />
                </DataGridScrollArea>
                <DataGridPagination />
              </DataGridContainer>
            </DataGrid>
          )}
        </TabsContent>

        <TabsContent className="mt-6" value="settings">
          <div className="grid gap-4 md:grid-cols-2">
            <Card>
              <CardHeader>
                <CardTitle>Configuration</CardTitle>
              </CardHeader>
              <CardContent className="space-y-3">
                <ConfigRow
                  icon={GlobeIcon}
                  label="Endpoint"
                  value={webhook.webhook_url}
                />
                <ConfigRow
                  icon={ClockIcon}
                  label="Created"
                  value={
                    <PlainValue>
                      <RelativeTime value={webhook.created_at} />
                    </PlainValue>
                  }
                />
                <ConfigRow
                  action={
                    <StatusBadge
                      label={webhook.enabled ? "Enabled" : "Disabled"}
                      status={webhook.enabled ? "enabled" : "disabled"}
                    />
                  }
                  label="Status"
                />
              </CardContent>
            </Card>

            <Card>
              <CardHeader>
                <CardTitle>Subscribed events</CardTitle>
              </CardHeader>
              <CardContent>
                <div className="flex flex-wrap gap-1.5">
                  {(webhook.event_types ?? []).map((event) => (
                    <Badge key={event} variant="secondary">
                      {event}
                    </Badge>
                  ))}
                </div>
              </CardContent>
            </Card>

            <WebhookRunsCard
              canWrite={permissions.canWriteWebhooks}
              webhook={webhook}
            />
          </div>
        </TabsContent>
      </Tabs>
    </Shell>
  );
}
