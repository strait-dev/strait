import { HugeiconsIcon } from "@hugeicons/react";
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
  DataGridSelectionBar,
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
import { createFileRoute } from "@tanstack/react-router";
import { useRef, useState } from "react";
import DetailPageSkeleton from "@/components/common/detail-page-skeleton";
import EntityNotFound from "@/components/common/entity-not-found";
import ErrorComponent from "@/components/common/error-component";
import { PageHeading } from "@/components/common/page-heading";
import { PeriodPicker } from "@/components/common/period-picker";
import { PlainValue } from "@/components/common/plain-value";
import RunDetailSheet from "@/components/dashboard/run-detail-sheet";
import { withDurationBars } from "@/components/run-history/columns";
import type { HealthNumbers } from "@/components/run-history/health-numbers";
import { DurationScale } from "@/components/run-history/run-duration";
import { RunHealth } from "@/components/run-history/run-health";
import { Tags } from "@/components/run-history/tags";
import { useRowHighlights } from "@/components/run-history/use-live-rows";
import { RunRows } from "@/components/runs/recent-runs";
import { TargetSchedules } from "@/components/schedules/target-schedules";
import { RESOURCE_TABLE_CLASS_NAMES } from "@/components/tables/resource-table";
import { createRunColumns } from "@/components/tables/runs-columns";
import { TableEmpty } from "@/components/tables/table-empty";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type {
  Job,
  JobHealthResponse,
  PaginatedResponse,
  RunSummary,
} from "@/hooks/api/types";
import {
  jobHealthQueryOptions,
  jobQueryOptions,
  usePauseJob,
  useResumeJob,
  useTriggerJob,
} from "@/hooks/api/use-jobs";
import {
  runsQueryOptions,
  useCancelRun,
  useReplayRun,
} from "@/hooks/api/use-runs";
import {
  type ProjectPermissionFlags,
  useProjectPermissions,
} from "@/hooks/auth/use-project-permissions";
import { useAppReactTable } from "@/hooks/use-app-react-table";
import { useHydratedTableData } from "@/hooks/use-hydrated-table-data";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { formatMillis } from "@/lib/format";
import {
  ActivityIcon,
  ClockIcon,
  EyeIcon,
  GlobeIcon,
  PauseActionIcon,
  PlayActionIcon,
  RefreshIcon,
  XCircleIcon,
} from "@/lib/icons";
import { loadEntityOrNotFound } from "@/lib/missing-entity";
import { idParams } from "@/lib/public-id";
import {
  canReplayRun,
  scheduleResourcePermissions,
} from "@/lib/resource-permissions";
import { runEnded } from "@/lib/run-status";
import { seo } from "@/lib/seo";
import { useInteractiveRowClickGuard } from "@/lib/table-interactions";
import type { AppRouteContext } from "@/routes/app/layout";

/** How many of the newest runs the page reads, for its chart and its table. */
const SHOWN_RUNS = 100;

export const Route = createFileRoute("/app/jobs/$id")({
  params: idParams("job"),
  loader: async ({ context, params }) => {
    const { session } = context as AppRouteContext;
    await loadEntityOrNotFound(
      "job",
      params.id,
      () => context.queryClient.ensureQueryData(jobQueryOptions(params.id)),
      () =>
        context.queryClient.ensureQueryData(
          runsQueryOptions({ target_id: params.id, limit: SHOWN_RUNS })
        ),
      () =>
        context.queryClient.ensureQueryData(
          jobHealthQueryOptions(params.id, "7d")
        )
    );
    return { session };
  },
  head: () => ({ meta: seo({ title: "Job" }) }),
  pendingComponent: DetailPageSkeleton,
  errorComponent: ErrorComponent,
  notFoundComponent: () => (
    <Shell>
      <EntityNotFound backTo="/app/jobs" entity="Job" />
    </Shell>
  ),
  component: JobDetailPage,
});

type HealthWindow = "1h" | "1d" | "7d" | "30d";

const HEALTH_WINDOWS: { value: HealthWindow; label: string }[] = [
  { value: "1h", label: "1 hour" },
  { value: "1d", label: "24 hours" },
  { value: "7d", label: "7 days" },
  { value: "30d", label: "30 days" },
];

const SECOND = 1000;

/** The totals that the API counts for the period, whatever the number of runs in it. */
function healthNumbers(health: JobHealthResponse): HealthNumbers {
  const others = [
    { label: "timed out", count: health.timed_out_runs },
    { label: "canceled", count: health.canceled_runs },
    { label: "expired", count: health.expired_runs },
  ].filter(({ count }) => count > 0);
  const duration = (seconds: number) =>
    health.total_runs > 0 ? formatMillis(seconds * SECOND) : "-";
  return {
    successRate: health.total_runs > 0 ? health.success_rate : null,
    detail:
      health.total_runs > 0
        ? `${health.completed_runs.toLocaleString()} completed`
        : "No runs in this period",
    others: [
      { label: "Total runs", value: health.total_runs.toLocaleString() },
      { label: "Avg duration", value: duration(health.avg_duration_secs) },
      { label: "95% end within", value: duration(health.p95_duration_secs) },
      {
        label: "Failed runs",
        value: health.failed_runs.toLocaleString(),
        note: others
          .map(({ count, label }) => `${count.toLocaleString()} ${label}`)
          .join(", "),
      },
    ],
  };
}

type JobHeaderActionsProps = {
  isHydrated: boolean;
  isPaused: boolean;
  job: Job;
  permissions: ProjectPermissionFlags;
  pauseJob: ReturnType<typeof usePauseJob>;
  resumeJob: ReturnType<typeof useResumeJob>;
  triggerJob: ReturnType<typeof useTriggerJob>;
};

/** How often a run of the job is tried, and how the waits between the tries grow. */
function retrySummary(job: Job) {
  const attempts =
    job.max_attempts === 1 ? "1 attempt" : `${job.max_attempts} attempts`;
  const backoff = job.retry_policy?.backoff ?? job.retry_strategy;
  return backoff ? `${attempts} (${backoff})` : attempts;
}

function JobHeaderActions({
  isHydrated,
  isPaused,
  job,
  permissions,
  pauseJob,
  resumeJob,
  triggerJob,
}: JobHeaderActionsProps) {
  return (
    <div className="flex gap-2">
      {permissions.canWriteJobs && (
        <Button
          disabled={!isHydrated || pauseJob.isPending || resumeJob.isPending}
          onClick={() =>
            isPaused
              ? resumeJob.mutate({ id: job.id })
              : pauseJob.mutate({ id: job.id })
          }
          variant="outline"
        >
          <HugeiconsIcon
            className="size-4"
            icon={isPaused ? PlayActionIcon : PauseActionIcon}
          />
          {isPaused ? "Resume" : "Pause"}
        </Button>
      )}
      {permissions.canTriggerJobs && (
        <Button
          disabled={!isHydrated || triggerJob.isPending}
          onClick={() => triggerJob.mutate({ id: job.id })}
          variant="brand-solid"
        >
          <HugeiconsIcon className="size-4" icon={PlayActionIcon} />
          {triggerJob.isPending ? "Triggering…" : "Trigger"}
        </Button>
      )}
    </div>
  );
}

function JobDetailPage() {
  const rowClickGuard = useInteractiveRowClickGuard();
  const { id } = Route.useParams();
  const { session } = Route.useLoaderData();
  usePageEvent("job_detail_viewed", { job_id: id });
  const { data: job } = useSuspenseQuery(jobQueryOptions(id)) as {
    data: Job | undefined;
  };
  const { data: runsData } = useSuspenseQuery(
    runsQueryOptions({ target_id: id, limit: SHOWN_RUNS })
  ) as {
    data: PaginatedResponse<RunSummary> | undefined;
  };

  const [activeTab, setActiveTab] = useState("overview");
  const [healthWindow, setHealthWindow] = useState<HealthWindow>("7d");
  const [selectedRun, setSelectedRun] = useState<RunSummary | null>(null);
  const [sheetOpen, setSheetOpen] = useState(false);
  const [rowSelection, setRowSelection] = useState<Record<string, true>>({});
  const isHydrated = useIsHydrated();

  const { data: health } = useQuery(jobHealthQueryOptions(id, healthWindow));

  const triggerJob = useTriggerJob();
  const pauseJob = usePauseJob();
  const resumeJob = useResumeJob();
  const replayRun = useReplayRun();
  const cancelRun = useCancelRun();
  const { permissions } = useProjectPermissions(session.user.activeProjectId);

  const jobRuns = runsData?.data ?? [];
  const tableData = useHydratedTableData(jobRuns);
  const tableRef = useRef<HTMLDivElement>(null);
  useRowHighlights(tableRef, runsData?.data, id);

  const table = useAppReactTable({
    data: tableData.data,
    columns: withDurationBars(
      createRunColumns({
        onView: (run) => handleRowClick(run),
        canReplay: (run) => canReplayRun(permissions, run),
        onReplay: (run) => replayRun.mutate({ run_id: run.id }),
        onCancel: permissions.canWriteRuns
          ? (run) => cancelRun.mutate({ run_id: run.id })
          : undefined,
      })
    ),
    enableRowSelection: true,
    onRowSelectionChange: setRowSelection,
    state: { rowSelection },
    getRowId: (row) => row.id,
  });

  const selectedRuns = jobRuns.filter((run) => rowSelection[run.id]);
  const replayable = selectedRuns.filter(
    (run) => runEnded(run.status) && canReplayRun(permissions, run)
  );
  const cancelable = permissions.canWriteRuns
    ? selectedRuns.filter((run) => !runEnded(run.status))
    : [];

  function handleRowClick(run: RunSummary) {
    setSelectedRun(run);
    setSheetOpen(true);
  }

  if (!job) {
    return (
      <Shell>
        <EntityNotFound backTo="/app/jobs" entity="Job" />
      </Shell>
    );
  }

  const isPaused = !!job.paused_at || !job.enabled;

  return (
    <Shell>
      <PageHeading
        actions={
          <JobHeaderActions
            isHydrated={isHydrated}
            isPaused={isPaused}
            job={job}
            pauseJob={pauseJob}
            permissions={permissions}
            resumeJob={resumeJob}
            triggerJob={triggerJob}
          />
        }
        badge={<StatusBadge showDot status={isPaused ? "paused" : "enabled"} />}
        description={job.description}
        title={job.name}
      />

      {/* Tabs */}
      <Tabs className="w-full" onValueChange={setActiveTab} value={activeTab}>
        <TabsList>
          <TabsTrigger value="overview">Overview</TabsTrigger>
          <TabsTrigger value="runs">Recent runs</TabsTrigger>
        </TabsList>

        <TabsContent className="mt-6 space-y-6" value="overview">
          <RunHealth
            emptyHint="Trigger the job to start one."
            numbers={health ? healthNumbers(health) : undefined}
            period={
              <PeriodPicker
                onChange={setHealthWindow}
                options={HEALTH_WINDOWS}
                value={healthWindow}
              />
            }
            runs={jobRuns}
          />

          <div className="grid items-start gap-6 lg:grid-cols-[minmax(0,3fr)_minmax(0,2fr)]">
            <div className="flex flex-col gap-6">
              <Card>
                <CardHeader className="pb-1">
                  <CardTitle level={2}>Latest runs</CardTitle>
                </CardHeader>
                <CardContent>
                  <RunRows runs={jobRuns} />
                </CardContent>
              </Card>
              <TargetSchedules
                canCreate={scheduleResourcePermissions(
                  permissions
                ).kinds.includes("job")}
                target={{ kind: "job", id }}
              />
            </div>

            <Card>
              <CardHeader className="pb-3">
                <CardTitle level={2}>Configuration</CardTitle>
              </CardHeader>
              <CardContent className="space-y-3">
                <ConfigRow
                  icon={GlobeIcon}
                  label="Endpoint"
                  value={job.endpoint_url || "-"}
                />
                <ConfigRow
                  icon={RefreshIcon}
                  label="Retry"
                  value={<PlainValue>{retrySummary(job)}</PlainValue>}
                />
                <ConfigRow
                  icon={ClockIcon}
                  label="Timeout"
                  value={<PlainValue>{job.timeout_secs}s</PlainValue>}
                />
                <Tags tags={job.tags} />
              </CardContent>
            </Card>
          </div>
        </TabsContent>

        <TabsContent className="mt-6" value="runs">
          <DurationScale runs={jobRuns}>
            <div onClickCapture={rowClickGuard.onClickCapture} ref={tableRef}>
              <DataGrid
                emptyMessage={
                  <TableEmpty
                    description="No runs yet. Trigger this job to start an execution."
                    icon={ActivityIcon}
                    title="No runs found"
                  />
                }
                loading={tableData.isLoading}
                onRowClick={rowClickGuard.guardRowClick(handleRowClick)}
                recordCount={tableData.isHydrated ? jobRuns.length : 0}
                table={table}
                tableClassNames={RESOURCE_TABLE_CLASS_NAMES}
              >
                <DataGridContainer>
                  <DataGridScrollArea>
                    <DataGridTable />
                  </DataGridScrollArea>
                  <DataGridPagination />
                </DataGridContainer>
                <DataGridSelectionBar
                  actions={[
                    ...(selectedRuns.length === 1
                      ? [
                          {
                            label: "View",
                            icon: EyeIcon,
                            onClick: () => handleRowClick(selectedRuns[0]),
                          },
                        ]
                      : []),
                    ...(replayable.length > 0
                      ? [
                          {
                            label: "Replay",
                            icon: RefreshIcon,
                            onClick: () => {
                              for (const run of replayable) {
                                replayRun.mutate({ run_id: run.id });
                              }
                            },
                          },
                        ]
                      : []),
                    ...(cancelable.length > 0
                      ? [
                          {
                            label: "Cancel",
                            icon: XCircleIcon,
                            onClick: () => {
                              for (const run of cancelable) {
                                cancelRun.mutate({ run_id: run.id });
                              }
                            },
                            variant: "destructive" as const,
                          },
                        ]
                      : []),
                  ]}
                />
              </DataGrid>
            </div>
          </DurationScale>

          <RunDetailSheet
            onOpenChange={setSheetOpen}
            open={sheetOpen}
            permissions={permissions}
            run={selectedRun}
          />
        </TabsContent>
      </Tabs>
    </Shell>
  );
}
