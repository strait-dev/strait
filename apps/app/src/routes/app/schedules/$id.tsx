import { HugeiconsIcon } from "@hugeicons/react";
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
import { useQuery, useSuspenseQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { useState } from "react";
import { ConfirmDelete } from "@/components/common/confirm-delete";
import DetailPageSkeleton from "@/components/common/detail-page-skeleton";
import EntityNotFound from "@/components/common/entity-not-found";
import ErrorComponent from "@/components/common/error-component";
import { PageHeading } from "@/components/common/page-heading";
import { ResourceGrid } from "@/components/common/resource-grid";
import { withDurationBars } from "@/components/run-history/columns";
import { numbersOfRuns } from "@/components/run-history/health-numbers";
import { DurationScale } from "@/components/run-history/run-duration";
import { RunHealth } from "@/components/run-history/run-health";
import { TargetNames } from "@/components/run-history/target-names";
import { RunTargetLink } from "@/components/runs/run-target";
import {
  CodeScheduleBadge,
  deleteScheduleText,
} from "@/components/schedules/code-schedule";
import { NextRun } from "@/components/schedules/next-runs";
import { PauseScheduleDialog } from "@/components/schedules/pause-schedule-dialog";
import {
  OVERLAP_LABELS,
  ScheduleFormDialog,
} from "@/components/schedules/schedule-form-dialog";
import {
  LastRefusal,
  ScheduleStatus,
} from "@/components/schedules/schedule-status";
import { TargetSchedules } from "@/components/schedules/target-schedules";
import { createRunColumns } from "@/components/tables/runs-columns";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type {
  PaginatedResponse,
  RunSummary,
  Schedule,
} from "@/hooks/api/types";
import { runsQueryOptions } from "@/hooks/api/use-runs";
import {
  scheduleQueryOptions,
  useDeleteSchedule,
  useResumeSchedule,
} from "@/hooks/api/use-schedules";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import {
  ActivityIcon,
  PauseActionIcon,
  PencilEditIcon,
  PlayActionIcon,
  TrashIcon,
} from "@/lib/icons";
import { loadEntityOrNotFound } from "@/lib/missing-entity";
import { idParams } from "@/lib/public-id";
import { scheduleResourcePermissions } from "@/lib/resource-permissions";
import { seo } from "@/lib/seo";
import { RUN_KIND_LABELS } from "@/lib/status";
import type { AppRouteContext } from "@/routes/app/layout";

export const Route = createFileRoute("/app/schedules/$id")({
  params: idParams("sched"),
  loader: async ({ context, params }) => {
    const { session } = context as AppRouteContext;
    await loadEntityOrNotFound("sched", params.id, () =>
      context.queryClient.ensureQueryData(scheduleQueryOptions(params.id))
    );
    return { session };
  },
  head: () => ({ meta: seo({ title: "Schedule" }) }),
  pendingComponent: DetailPageSkeleton,
  errorComponent: ErrorComponent,
  notFoundComponent: () => (
    <Shell>
      <EntityNotFound backTo="/app/schedules" entity="Schedule" />
    </Shell>
  ),
  component: ScheduleDetailPage,
});

/** How many of the newest runs of the schedule the page shows. */
const SHOWN_RUNS = 100;

const RUN_COLUMNS = withDurationBars(
  createRunColumns().filter(
    ({ id }) => id !== "select" && id !== "actions" && id !== "target"
  )
);

function ScheduleDetailPage() {
  const { id } = Route.useParams();
  const { session } = Route.useLoaderData();
  const navigate = Route.useNavigate();
  usePageEvent("schedule_detail_viewed", { schedule_id: id });
  const isHydrated = useIsHydrated();
  const { data: schedule } = useSuspenseQuery(scheduleQueryOptions(id)) as {
    data: Schedule;
  };
  const {
    data: runs,
    isError,
    refetch,
  } = useQuery({
    ...runsQueryOptions({ schedule_id: id, limit: SHOWN_RUNS }),
    // The runs of the schedule shown before must not stand in for these.
    placeholderData: undefined,
    throwOnError: false,
  }) as {
    data: PaginatedResponse<RunSummary> | undefined;
    isError: boolean;
    refetch: () => void;
  };
  const resumeSchedule = useResumeSchedule();
  const deleteSchedule = useDeleteSchedule();
  const { permissions } = useProjectPermissions(session.user.activeProjectId);
  const { canCreate, canStart, canStop, kinds } =
    scheduleResourcePermissions(permissions);
  const [dialog, setDialog] = useState<"edit" | "pause" | "delete" | null>(
    null
  );
  const close = () => setDialog(null);
  const mayStart = canStart(schedule);

  return (
    <Shell>
      <PageHeading
        actions={
          <>
            {mayStart ? (
              <Button
                disabled={!isHydrated}
                onClick={() => setDialog("edit")}
                variant="outline"
              >
                <HugeiconsIcon className="size-4" icon={PencilEditIcon} />
                Edit
              </Button>
            ) : null}
            {canStop && !schedule.paused_at ? (
              <Button
                disabled={!isHydrated}
                onClick={() => setDialog("pause")}
                variant="outline"
              >
                <HugeiconsIcon className="size-4" icon={PauseActionIcon} />
                Pause
              </Button>
            ) : null}
            {mayStart && schedule.paused_at ? (
              <Button
                disabled={!isHydrated || resumeSchedule.isPending}
                onClick={() => resumeSchedule.mutate({ id })}
                variant="outline"
              >
                <HugeiconsIcon className="size-4" icon={PlayActionIcon} />
                Resume
              </Button>
            ) : null}
            {canStop ? (
              <Button
                disabled={!isHydrated || deleteSchedule.isPending}
                onClick={() => setDialog("delete")}
                variant="destructive"
              >
                <HugeiconsIcon className="size-4" icon={TrashIcon} />
                Delete
              </Button>
            ) : null}
          </>
        }
        badge={
          <>
            <ScheduleStatus schedule={schedule} />
            <CodeScheduleBadge schedule={schedule} />
          </>
        }
        description={
          schedule.paused_at && schedule.pause_reason
            ? `Paused: ${schedule.pause_reason}`
            : undefined
        }
        title={schedule.name}
      />

      <div className="flex flex-col gap-6">
        <TargetNames kinds={[schedule.target.kind]}>
          <NextRun schedule={schedule} />
        </TargetNames>
        <RunHealth
          emptyHint="The first one starts at the next time of the schedule."
          isError={isError}
          numbers={runs ? numbersOfRuns(runs.data, runs.has_more) : undefined}
          onRetry={refetch}
          runs={runs?.data}
        />

        <div className="grid items-start gap-6 lg:grid-cols-2">
          <Card>
            <CardHeader>
              <CardTitle level={2}>Configuration</CardTitle>
            </CardHeader>
            <CardContent>
              <DescriptionList orientation="horizontal" size="sm">
                <DescriptionTerm>Starts</DescriptionTerm>
                <DescriptionDetails>
                  {RUN_KIND_LABELS[schedule.target.kind]}{" "}
                  <RunTargetLink full run={schedule} />
                </DescriptionDetails>
                <DescriptionTerm>Cron</DescriptionTerm>
                <DescriptionDetails className="font-mono">
                  {schedule.cron}
                </DescriptionDetails>
                <DescriptionTerm>Timezone</DescriptionTerm>
                <DescriptionDetails>
                  {schedule.timezone || "That of the project"}
                </DescriptionDetails>
                <DescriptionTerm>Overlap</DescriptionTerm>
                <DescriptionDetails>
                  {OVERLAP_LABELS[schedule.overlap_policy]}
                </DescriptionDetails>
                <DescriptionTerm>Last refusal</DescriptionTerm>
                <DescriptionDetails>
                  <LastRefusal schedule={schedule} />
                </DescriptionDetails>
              </DescriptionList>
              {schedule.payload === undefined ||
              schedule.payload === null ? null : (
                <pre className="mt-4 overflow-auto rounded-md border p-4 font-mono text-xs">
                  {JSON.stringify(schedule.payload, null, 2)}
                </pre>
              )}
            </CardContent>
          </Card>

          <TargetSchedules
            canCreate={canCreate && mayStart}
            except={schedule.id}
            target={schedule.target}
            title="Other schedules of its target"
          />
        </div>

        <div>
          <h2 className="pb-3 text-section-title">Runs it started</h2>
          <DurationScale runs={runs?.data ?? []}>
            <ResourceGrid
              columns={RUN_COLUMNS}
              empty={{
                icon: ActivityIcon,
                title: "No runs found",
                description: "This schedule has started no run yet.",
              }}
              label="Runs it started"
              rows={runs?.data ?? []}
            />
          </DurationScale>
        </div>
      </div>

      {dialog === "edit" ? (
        <ScheduleFormDialog kinds={kinds} onClose={close} schedule={schedule} />
      ) : null}
      {dialog === "pause" ? (
        <PauseScheduleDialog onClose={close} schedule={schedule} />
      ) : null}
      <ConfirmDelete
        description={deleteScheduleText(schedule)}
        onClose={close}
        onConfirm={() =>
          deleteSchedule.mutate(
            { id },
            { onSuccess: () => navigate({ to: "/app/schedules" }) }
          )
        }
        open={dialog === "delete"}
        title={`Delete ${schedule.name}?`}
      />
    </Shell>
  );
}
