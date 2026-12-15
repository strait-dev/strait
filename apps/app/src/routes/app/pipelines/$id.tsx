import { HugeiconsIcon } from "@hugeicons/react";
import { Badge } from "@strait/ui/components/badge";
import { Button } from "@strait/ui/components/button";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@strait/ui/components/card";
import { ConfigRow } from "@strait/ui/components/config-row";
import {
  DataGrid,
  DataGridContainer,
  DataGridPagination,
  DataGridScrollArea,
  DataGridTable,
} from "@strait/ui/components/data-grid";
import {
  Empty,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from "@strait/ui/components/empty";
import {
  Item,
  ItemActions,
  ItemContent,
  ItemGroup,
  ItemTitle,
} from "@strait/ui/components/item";
import { MetricCard } from "@strait/ui/components/metric-card";
import { Shell } from "@strait/ui/components/shell";
import { StatusBadge } from "@strait/ui/components/status-badge";
import {
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "@strait/ui/components/tabs";
import { useSuspenseQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import {
  type ColumnDef,
  getCoreRowModel,
  getPaginationRowModel,
  getSortedRowModel,
} from "@tanstack/react-table";
import { formatDistanceToNow } from "date-fns";
import { useState } from "react";
import DetailPageSkeleton from "@/components/common/detail-page-skeleton";
import EntityNotFound from "@/components/common/entity-not-found";
import ErrorComponent from "@/components/common/error-component";
import { RunIdCell } from "@/components/common/run-id-cell";
import PipelineDAGFlow from "@/components/dashboard/pipeline-dag-flow";
import {
  RESOURCE_TABLE_CLASS_NAMES,
  RESOURCE_TABLE_EMPTY_CLASS_NAME,
} from "@/components/tables/resource-table";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type {
  PaginatedResponse,
  Pipeline,
  PipelineRun,
  PipelineRunStatus,
  PipelineStep,
} from "@/hooks/api/types";
import {
  pipelineQueryOptions,
  pipelineRunsQueryOptions,
  pipelineStepsQueryOptions,
  usePausePipeline,
  useResumePipeline,
  useTriggerPipeline,
} from "@/hooks/api/use-pipelines";
import {
  type ProjectPermissionFlags,
  useProjectPermissions,
} from "@/hooks/auth/use-project-permissions";
import { useAppReactTable } from "@/hooks/use-app-react-table";
import { useHydratedTableData } from "@/hooks/use-hydrated-table-data";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import {
  ActivityIcon,
  CheckCircleIcon,
  ClockIcon,
  PauseActionIcon,
  PipelineIcon,
  PlayActionIcon,
  RefreshIcon,
  TagIcon,
} from "@/lib/icons";
import { loadEntityOrNotFound } from "@/lib/missing-entity";
import { shortRunId } from "@/lib/run-id";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

export const Route = createFileRoute("/app/pipelines/$id")({
  loader: async ({ context, params }) => {
    const { session } = context as AppRouteContext;
    await loadEntityOrNotFound(
      params.id,
      () =>
        context.queryClient.ensureQueryData(pipelineQueryOptions(params.id)),
      () =>
        context.queryClient.ensureQueryData(
          pipelineStepsQueryOptions(params.id)
        ),
      () =>
        context.queryClient.ensureQueryData(pipelineRunsQueryOptions(params.id))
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

function formatDurationMs(ms: number) {
  if (!Number.isFinite(ms) || ms < 0) {
    return "--";
  }
  if (ms < 1000) {
    return `${ms}ms`;
  }
  if (ms < 60_000) {
    return `${(ms / 1000).toFixed(1)}s`;
  }

  const minutes = Math.floor(ms / 60_000);
  const seconds = Math.round((ms % 60_000) / 1000);
  return `${minutes}m ${seconds}s`;
}

function formatPipelineRunDuration(run: PipelineRun) {
  if (!(run.started_at && run.finished_at)) {
    return "--";
  }

  return formatDurationMs(
    new Date(run.finished_at).getTime() - new Date(run.started_at).getTime()
  );
}

function averagePipelineRunDuration(runs: PipelineRun[]) {
  const durations = runs
    .map((run) => {
      if (!(run.started_at && run.finished_at)) {
        return null;
      }
      const ms =
        new Date(run.finished_at).getTime() -
        new Date(run.started_at).getTime();
      return Number.isFinite(ms) && ms >= 0 ? ms : null;
    })
    .filter((duration): duration is number => duration !== null);

  if (durations.length === 0) {
    return "--";
  }

  const avg =
    durations.reduce((sum, duration) => sum + duration, 0) / durations.length;
  return formatDurationMs(avg);
}

const pipelineRunColumns: ColumnDef<PipelineRun>[] = [
  {
    accessorKey: "id",
    header: "Run ID",
    cell: ({ row }) => <RunIdCell id={row.original.id} />,
  },
  {
    accessorKey: "status",
    header: "Status",
    cell: ({ row }) => (
      <StatusBadge status={row.original.status as PipelineRunStatus} />
    ),
  },
  {
    accessorKey: "triggered_by",
    header: "Trigger",
    cell: ({ row }) => (
      <Badge className="capitalize" variant="outline">
        {row.original.triggered_by}
      </Badge>
    ),
  },
  {
    id: "duration",
    header: "Duration",
    cell: ({ row }) => formatPipelineRunDuration(row.original),
  },
  {
    accessorKey: "error",
    header: "Error",
    cell: ({ row }) => (
      <span className="line-clamp-1 text-muted-foreground text-xs">
        {row.original.error || "--"}
      </span>
    ),
  },
  {
    accessorKey: "pipeline_version",
    header: "Version",
    cell: ({ row }) => (
      <Badge mono size="xs" variant="secondary-light">
        v{row.original.pipeline_version}
      </Badge>
    ),
  },
  {
    accessorKey: "created_at",
    header: "Started",
    cell: ({ row }) =>
      formatDistanceToNow(new Date(row.original.created_at), {
        addSuffix: true,
      }),
  },
];

type PipelineDagStep = {
  dependencies: string[];
  id: string;
  name: string;
  status: "pending";
  type: string;
};

function PipelineStepsCard({ steps }: { steps: PipelineDagStep[] }) {
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">Pipeline steps</CardTitle>
      </CardHeader>
      <CardContent>
        {steps.length === 0 ? (
          <p className="text-muted-foreground text-sm">
            No pipeline steps are available for the current version.
          </p>
        ) : (
          <ItemGroup>
            {steps.map((step, index) => {
              const dependencies = step.dependencies.filter(Boolean);
              return (
                <Item key={step.id} size="xs" variant="ghost">
                  <Badge mono size="xs" variant="secondary-light">
                    {index + 1}
                  </Badge>
                  <ItemContent>
                    <ItemTitle>{step.name}</ItemTitle>
                    <p className="text-muted-foreground text-xs">
                      {step.type}
                      {dependencies.length > 0
                        ? ` after ${dependencies.join(", ")}`
                        : " with no dependencies"}
                    </p>
                  </ItemContent>
                  <ItemActions>
                    <Badge size="xs" variant="outline">
                      {dependencies.length > 0
                        ? `${dependencies.length} dependency${
                            dependencies.length === 1 ? "" : "ies"
                          }`
                        : "root step"}
                    </Badge>
                  </ItemActions>
                </Item>
              );
            })}
          </ItemGroup>
        )}
      </CardContent>
    </Card>
  );
}

function FailureSummaryCard({ failedRuns }: { failedRuns: number }) {
  if (failedRuns === 0) {
    return null;
  }

  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">Failure summary</CardTitle>
      </CardHeader>
      <CardContent>
        <p className="text-muted-foreground text-sm">
          {failedRuns} recent pipeline run
          {failedRuns === 1 ? " has" : "s have"} failed or timed out. Open the
          Recent runs tab to inspect the failed run rows and errors.
        </p>
      </CardContent>
    </Card>
  );
}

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
      {permissions.canTriggerPipelines && (
        <Button
          disabled={!isHydrated || triggerPipeline.isPending}
          onClick={() => triggerPipeline.mutate({ pipelineId: pipeline.id })}
        >
          <HugeiconsIcon className="mr-1.5 size-3.5" icon={PlayActionIcon} />
          Trigger
        </Button>
      )}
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
            className="mr-1.5 size-3.5"
            icon={pipeline.enabled ? PauseActionIcon : PlayActionIcon}
          />
          {pipeline.enabled ? "Pause" : "Resume"}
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
  const { data: runsData } = useSuspenseQuery(pipelineRunsQueryOptions(id)) as {
    data: PaginatedResponse<PipelineRun> | undefined;
  };
  const runs = runsData?.data ?? [];
  const tableData = useHydratedTableData(runs);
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
    getCoreRowModel: getCoreRowModel(),
    getSortedRowModel: getSortedRowModel(),
    getPaginationRowModel: getPaginationRowModel(),
  });

  // Compute overview stats from runs
  const totalRuns = runs?.length ?? 0;
  const successfulRuns =
    runs?.filter((r) => r.status === "completed").length ?? 0;
  const failedRuns =
    runs?.filter((r) => r.status === "failed" || r.status === "timed_out")
      .length ?? 0;
  const successRate =
    totalRuns > 0 ? Math.round((successfulRuns / totalRuns) * 100) : 0;
  const avgDuration = averagePipelineRunDuration(runs);
  const recentRuns = (runs ?? []).slice(0, 5);

  if (!pipeline) {
    return (
      <Shell>
        <EntityNotFound backTo="/app/pipelines" entity="Pipeline" />
      </Shell>
    );
  }

  return (
    <Shell>
      {/* Header */}
      <div className="flex items-start justify-between pt-4 pb-6">
        <div className="flex flex-col gap-2">
          <div className="flex items-center gap-3">
            <h1 className="text-balance font-normal text-xl tracking-tight">
              {pipeline.name}
            </h1>
            <StatusBadge
              showDot
              status={pipeline.enabled ? "completed" : "paused"}
            />
          </div>
          {pipeline.description && (
            <p className="text-pretty text-muted-foreground text-sm">
              {pipeline.description}
            </p>
          )}
        </div>
        <PipelineActions permissions={permissions} pipeline={pipeline} />
      </div>

      {/* Tabs */}
      <Tabs className="w-full" onValueChange={setActiveTab} value={activeTab}>
        <TabsList>
          <TabsTrigger value="overview">Overview</TabsTrigger>
          <TabsTrigger value="dag">DAG</TabsTrigger>
          <TabsTrigger value="runs">Recent runs</TabsTrigger>
          <TabsTrigger value="settings">Settings</TabsTrigger>
        </TabsList>

        {/* Overview Tab */}
        <TabsContent className="mt-6 space-y-6" value="overview">
          {/* Stats row */}
          <div className="grid grid-cols-1 gap-4 sm:grid-cols-4">
            <MetricCard
              icon={CheckCircleIcon}
              size="sm"
              title="Success rate"
              value={`${successRate}%`}
            />
            <MetricCard
              icon={ActivityIcon}
              size="sm"
              title="Total runs"
              value={totalRuns}
            />
            <MetricCard
              icon={PipelineIcon}
              size="sm"
              title="Steps"
              value={dagSteps.length}
            />
            <MetricCard
              icon={ClockIcon}
              size="sm"
              title="Avg duration"
              value={avgDuration}
            />
          </div>

          <PipelineStepsCard steps={dagSteps} />

          {/* Recent activity timeline */}
          <Card>
            <CardHeader>
              <CardTitle className="text-sm">Recent activity</CardTitle>
            </CardHeader>
            <CardContent>
              {recentRuns.length === 0 ? (
                <p className="text-muted-foreground text-sm">
                  No recent activity.
                </p>
              ) : (
                <ItemGroup>
                  {recentRuns.map((run) => (
                    <Item key={run.id} size="xs" variant="ghost">
                      <StatusBadge
                        showDot
                        size="xs"
                        status={run.status as PipelineRunStatus}
                      />
                      <ItemContent>
                        <ItemTitle className="font-mono" title={run.id}>
                          {shortRunId(run.id)}
                        </ItemTitle>
                      </ItemContent>
                      <Badge size="xs" variant="outline">
                        {run.triggered_by}
                      </Badge>
                      {run.error ? (
                        <Badge size="xs" variant="destructive">
                          {run.error}
                        </Badge>
                      ) : null}
                      <ItemActions>
                        <span className="text-muted-foreground">
                          {formatPipelineRunDuration(run)}
                        </span>
                        <span>
                          {formatDistanceToNow(new Date(run.created_at), {
                            addSuffix: true,
                          })}
                        </span>
                      </ItemActions>
                    </Item>
                  ))}
                </ItemGroup>
              )}
            </CardContent>
          </Card>
          <FailureSummaryCard failedRuns={failedRuns} />
        </TabsContent>

        {/* DAG Tab */}
        <TabsContent className="mt-6 space-y-4" value="dag">
          <Card>
            <CardContent className="p-0">
              <PipelineDAGFlow steps={dagSteps} />
            </CardContent>
          </Card>
        </TabsContent>

        {/* Recent runs Tab */}
        <TabsContent className="mt-6" value="runs">
          <DataGrid
            emptyMessage={
              <Empty className={RESOURCE_TABLE_EMPTY_CLASS_NAME}>
                <EmptyHeader>
                  <EmptyMedia media="icon" size="lg">
                    <HugeiconsIcon
                      className="size-6 text-foreground"
                      icon={ActivityIcon}
                    />
                  </EmptyMedia>
                  <EmptyTitle>No runs found</EmptyTitle>
                  <EmptyDescription>
                    No runs yet. Trigger this pipeline to start an execution.
                  </EmptyDescription>
                </EmptyHeader>
              </Empty>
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
        </TabsContent>

        {/* Settings Tab */}
        <TabsContent className="mt-6 space-y-6" value="settings">
          {/* Configuration */}
          <Card>
            <CardHeader>
              <CardTitle className="font-medium text-muted-foreground text-xs uppercase tracking-wider">
                Configuration
              </CardTitle>
            </CardHeader>
            <CardContent className="space-y-2.5">
              <ConfigRow
                icon={ClockIcon}
                label="Timeout"
                value={`${pipeline.timeout_secs}s`}
              />
              <ConfigRow
                icon={RefreshIcon}
                label="Max concurrent runs"
                value={String(pipeline.max_concurrent_runs)}
              />
              <ConfigRow
                icon={RefreshIcon}
                label="Max parallel steps"
                value={String(pipeline.max_parallel_steps)}
              />
              <ConfigRow
                icon={ClockIcon}
                label="Schedule"
                value={pipeline.cron || "Manual"}
              />
              {pipeline.cron_timezone && (
                <ConfigRow
                  icon={ClockIcon}
                  label="Timezone"
                  value={pipeline.cron_timezone}
                />
              )}
              <ConfigRow
                icon={RefreshIcon}
                label="Schedule overlap"
                value={pipeline.cron_overlap_policy || "allow"}
              />
              <ConfigRow
                icon={RefreshIcon}
                label="Version policy"
                value={pipeline.version_policy}
              />
            </CardContent>
          </Card>

          {/* Tags */}
          {pipeline.tags && Object.keys(pipeline.tags).length > 0 && (
            <Card>
              <CardHeader>
                <CardTitle className="flex items-center gap-1.5 font-medium text-muted-foreground text-xs uppercase tracking-wider">
                  <HugeiconsIcon icon={TagIcon} size={12} />
                  Tags
                </CardTitle>
              </CardHeader>
              <CardContent className="flex flex-wrap gap-1.5">
                {Object.entries(pipeline.tags).map(([key, val]) => (
                  <Badge key={key} variant="secondary">
                    {key}: {val}
                  </Badge>
                ))}
              </CardContent>
            </Card>
          )}
        </TabsContent>
      </Tabs>
    </Shell>
  );
}
