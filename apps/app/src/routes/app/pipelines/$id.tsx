import { HugeiconsIcon } from "@hugeicons/react";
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
import { Skeleton } from "@setluca/ui/components/skeleton";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import {
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "@setluca/ui/components/tabs";
import { useSuspenseQuery } from "@tanstack/react-query";
import { createFileRoute, Link } from "@tanstack/react-router";
import { lazy, Suspense, useRef, useState } from "react";
import DetailPageSkeleton from "@/components/common/detail-page-skeleton";
import EntityNotFound from "@/components/common/entity-not-found";
import ErrorComponent from "@/components/common/error-component";
import { PageHeading } from "@/components/common/page-heading";
import { PlainValue } from "@/components/common/plain-value";
import { RelativeTime } from "@/components/common/relative-time";
import { numbersOfRuns } from "@/components/run-history/health-numbers";
import {
  DurationScale,
  RunDuration,
} from "@/components/run-history/run-duration";
import { RunHealth } from "@/components/run-history/run-health";
import { Tags } from "@/components/run-history/tags";
import { useRowHighlights } from "@/components/run-history/use-live-rows";
import { RunRows } from "@/components/runs/recent-runs";
import { TargetSchedules } from "@/components/schedules/target-schedules";
import { RESOURCE_TABLE_CLASS_NAMES } from "@/components/tables/resource-table";
import { TableEmpty } from "@/components/tables/table-empty";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type {
  PaginatedResponse,
  Pipeline,
  PipelineStep,
  RunSummary,
} from "@/hooks/api/types";
import {
  pipelineQueryOptions,
  pipelineStepsQueryOptions,
  usePausePipeline,
  useResumePipeline,
  useTriggerPipeline,
} from "@/hooks/api/use-pipelines";
import { runsQueryOptions } from "@/hooks/api/use-runs";
import {
  type ProjectPermissionFlags,
  useProjectPermissions,
} from "@/hooks/auth/use-project-permissions";
import {
  type AppColumnDef,
  useAppReactTable,
} from "@/hooks/use-app-react-table";
import { useHydratedTableData } from "@/hooks/use-hydrated-table-data";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { formatLimit } from "@/lib/format";
import {
  ActivityIcon,
  ClockIcon,
  PauseActionIcon,
  PlayActionIcon,
  RefreshIcon,
} from "@/lib/icons";
import { loadEntityOrNotFound } from "@/lib/missing-entity";
import { idParams } from "@/lib/public-id";
import { scheduleResourcePermissions } from "@/lib/resource-permissions";
import { shortRunId } from "@/lib/run-id";
import { seo } from "@/lib/seo";
import { triggerLabel } from "@/lib/status";
import type { AppRouteContext } from "@/routes/app/layout";

/** The graph library is large, and the health above it does not wait for it. */
const PipelineDAGFlow = lazy(
  () => import("@/components/dashboard/pipeline-dag-flow")
);

/** How many of the newest runs the page reads, for its chart and its table. */
const SHOWN_RUNS = 100;

export const Route = createFileRoute("/app/pipelines/$id")({
  params: idParams("pipe"),
  loader: async ({ context, params }) => {
    const { session } = context as AppRouteContext;
    await loadEntityOrNotFound(
      "pipe",
      params.id,
      () =>
        context.queryClient.ensureQueryData(pipelineQueryOptions(params.id)),
      () =>
        context.queryClient.ensureQueryData(
          pipelineStepsQueryOptions(params.id)
        ),
      () =>
        context.queryClient.ensureQueryData(
          runsQueryOptions({ target_id: params.id, limit: SHOWN_RUNS })
        )
    );
    return { session };
  },
  head: () => ({ meta: seo({ title: "Pipeline" }) }),
  pendingComponent: DetailPageSkeleton,
  errorComponent: ErrorComponent,
  notFoundComponent: () => (
    <Shell>
      <EntityNotFound backTo="/app/pipelines" entity="Pipeline" />
    </Shell>
  ),
  component: PipelineDetailPage,
});

const pipelineRunColumns: AppColumnDef<RunSummary>[] = [
  {
    accessorKey: "id",
    header: "Run ID",
    cell: ({ row }) => (
      <Link
        className="font-mono text-xs hover:underline"
        params={{ id: row.original.id }}
        title={row.original.id}
        to="/app/runs/$id"
      >
        {shortRunId(row.original.id)}
      </Link>
    ),
  },
  {
    accessorKey: "status",
    header: "Status",
    cell: ({ row }) => <StatusBadge status={row.original.status} />,
  },
  {
    accessorKey: "triggered_by",
    header: "Trigger",
    cell: ({ row }) => (
      <Badge variant="outline">{triggerLabel(row.original.triggered_by)}</Badge>
    ),
  },
  {
    id: "duration",
    header: "Duration",
    cell: ({ row }) => <RunDuration run={row.original} />,
  },
  {
    accessorKey: "error",
    header: "Error",
    cell: ({ row }) => (
      <span className="line-clamp-1 text-muted-foreground text-xs">
        {row.original.error || "-"}
      </span>
    ),
  },
  {
    id: "version",
    header: "Version",
    cell: ({ row }) => (
      <Badge className="font-mono" variant="secondary-light">
        v{row.original.target.version}
      </Badge>
    ),
  },
  {
    accessorKey: "created_at",
    header: "Started",
    cell: ({ row }) => <RelativeTime value={row.original.created_at} />,
  },
];

function PipelineActions({
  permissions,
  pipeline,
}: {
  permissions: ProjectPermissionFlags;
  pipeline: Pipeline;
}) {
  const isHydrated = useIsHydrated();
  const triggerPipeline = useTriggerPipeline();
  const pausePipeline = usePausePipeline();
  const resumePipeline = useResumePipeline();

  return (
    <div className="flex gap-2">
      {permissions.canWritePipelines && (
        <Button
          disabled={
            !isHydrated || pausePipeline.isPending || resumePipeline.isPending
          }
          onClick={() =>
            pipeline.enabled
              ? pausePipeline.mutate({ pipelineId: pipeline.id })
              : resumePipeline.mutate({ pipelineId: pipeline.id })
          }
          variant="outline"
        >
          <HugeiconsIcon
            className="size-4"
            icon={pipeline.enabled ? PauseActionIcon : PlayActionIcon}
          />
          {pipeline.enabled ? "Pause" : "Resume"}
        </Button>
      )}
      {permissions.canTriggerPipelines && (
        <Button
          disabled={!isHydrated || triggerPipeline.isPending}
          onClick={() => triggerPipeline.mutate({ pipelineId: pipeline.id })}
          variant="brand-solid"
        >
          <HugeiconsIcon className="size-4" icon={PlayActionIcon} />
          Trigger
        </Button>
      )}
    </div>
  );
}

function PipelineDetailPage() {
  const { id } = Route.useParams();
  const { session } = Route.useLoaderData();
  usePageEvent("pipeline_detail_viewed", { pipeline_id: id });
  const { data: pipeline } = useSuspenseQuery(pipelineQueryOptions(id)) as {
    data: Pipeline | undefined;
  };
  const { data: apiSteps } = useSuspenseQuery(
    pipelineStepsQueryOptions(id)
  ) as { data: PipelineStep[] | undefined };
  const { data: runsData } = useSuspenseQuery(
    runsQueryOptions({ target_id: id, limit: SHOWN_RUNS })
  ) as {
    data: PaginatedResponse<RunSummary> | undefined;
  };
  const runs = runsData?.data ?? [];
  const tableData = useHydratedTableData(runs);
  const tableRef = useRef<HTMLDivElement>(null);
  useRowHighlights(tableRef, runsData?.data, id);
  const { permissions } = useProjectPermissions(session.user.activeProjectId);
  const [activeTab, setActiveTab] = useState("overview");

  // Map API steps to the shape PipelineDAGFlow expects
  const dagSteps = (apiSteps ?? []).map((s: PipelineStep) => ({
    id: s.step_ref || s.id,
    name: s.step_ref,
    type: s.step_type ?? "job",
    status: "pending" as const,
    dependencies: s.depends_on ?? [],
  }));

  const runsTable = useAppReactTable({
    data: tableData.data,
    columns: pipelineRunColumns,
  });

  if (!pipeline) {
    return (
      <Shell>
        <EntityNotFound backTo="/app/pipelines" entity="Pipeline" />
      </Shell>
    );
  }

  return (
    <Shell>
      <PageHeading
        actions={
          <PipelineActions permissions={permissions} pipeline={pipeline} />
        }
        badge={
          <StatusBadge
            showDot
            status={pipeline.enabled ? "enabled" : "paused"}
          />
        }
        description={pipeline.description}
        title={pipeline.name}
      />

      {/* Tabs */}
      <Tabs className="w-full" onValueChange={setActiveTab} value={activeTab}>
        <TabsList>
          <TabsTrigger value="overview">Overview</TabsTrigger>
          <TabsTrigger value="runs">Recent runs</TabsTrigger>
          <TabsTrigger value="settings">Settings</TabsTrigger>
        </TabsList>

        {/* Overview Tab */}
        <TabsContent className="mt-6 space-y-6" value="overview">
          <RunHealth
            emptyHint="Trigger the pipeline to start one."
            numbers={numbersOfRuns(runs, runsData?.has_more ?? false)}
            runs={runs}
          />
          <section aria-label="Steps" className="space-y-3">
            <h2 className="text-section-title">Steps</h2>
            <Suspense fallback={<Skeleton className="h-[400px] w-full" />}>
              <PipelineDAGFlow steps={dagSteps} />
            </Suspense>
          </section>
          <Card>
            <CardHeader className="pb-1">
              <CardTitle level={2}>Latest runs</CardTitle>
            </CardHeader>
            <CardContent>
              <RunRows runs={runs} />
            </CardContent>
          </Card>
        </TabsContent>

        <TabsContent className="mt-6" value="runs">
          <DurationScale runs={runs}>
            <div ref={tableRef}>
              <DataGrid
                emptyMessage={
                  <TableEmpty
                    description="No runs yet. Trigger this pipeline to start an execution."
                    icon={ActivityIcon}
                    title="No runs found"
                  />
                }
                loading={tableData.isLoading}
                recordCount={tableData.isHydrated ? runs.length : 0}
                table={runsTable}
                tableClassNames={RESOURCE_TABLE_CLASS_NAMES}
              >
                <DataGridContainer>
                  <DataGridScrollArea>
                    <DataGridTable />
                  </DataGridScrollArea>
                  <DataGridPagination />
                </DataGridContainer>
              </DataGrid>
            </div>
          </DurationScale>
        </TabsContent>

        {/* Settings Tab */}
        <TabsContent className="mt-6 space-y-6" value="settings">
          {/* Configuration */}
          <Card>
            <CardHeader>
              <CardTitle level={2}>Configuration</CardTitle>
            </CardHeader>
            <CardContent className="space-y-2.5">
              <ConfigRow
                icon={ClockIcon}
                label="Timeout"
                value={
                  <PlainValue>
                    {formatLimit(pipeline.timeout_secs, "s")}
                  </PlainValue>
                }
              />
              <ConfigRow
                icon={RefreshIcon}
                label="Max concurrent runs"
                value={
                  <PlainValue>
                    {formatLimit(pipeline.max_concurrent_runs)}
                  </PlainValue>
                }
              />
              <ConfigRow
                icon={RefreshIcon}
                label="Max parallel steps"
                value={
                  <PlainValue>
                    {formatLimit(pipeline.max_parallel_steps)}
                  </PlainValue>
                }
              />
              <ConfigRow
                icon={RefreshIcon}
                label="Version policy"
                value={<PlainValue>{pipeline.version_policy}</PlainValue>}
              />
              <Tags tags={pipeline.tags} />
            </CardContent>
          </Card>

          <TargetSchedules
            canCreate={scheduleResourcePermissions(permissions).kinds.includes(
              "pipeline"
            )}
            target={{ kind: "pipeline", id }}
          />
        </TabsContent>
      </Tabs>
    </Shell>
  );
}
