import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@strait/ui/components/button";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@strait/ui/components/card";
import {
  DescriptionDetails,
  DescriptionList,
  DescriptionTerm,
} from "@strait/ui/components/description-list";
import { Shell } from "@strait/ui/components/shell";
import { useQuery, useSuspenseQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { useState } from "react";
import { ConfirmDelete } from "@/components/common/confirm-delete";
import DetailPageSkeleton from "@/components/common/detail-page-skeleton";
import EntityNotFound from "@/components/common/entity-not-found";
import ErrorComponent from "@/components/common/error-component";
import { ResourceGrid } from "@/components/common/resource-grid";
import { RunLink, RunTargetLink } from "@/components/runs/run-target";
import { PauseScheduleDialog } from "@/components/schedules/pause-schedule-dialog";
import {
  OVERLAP_LABELS,
  ScheduleFormDialog,
} from "@/components/schedules/schedule-form-dialog";
import {
  LastRefusal,
  NextFire,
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

function ScheduleDetailPage() {
  const { id } = Route.useParams();
  const { session } = Route.useLoaderData();
  const navigate = Route.useNavigate();
  usePageEvent("schedule_detail_viewed", { schedule_id: id });
  const isHydrated = useIsHydrated();
  const { data: schedule } = useSuspenseQuery(scheduleQueryOptions(id)) as {
    data: Schedule;
  };
  const { data: runs } = useQuery({
    ...runsQueryOptions({ schedule_id: id, limit: SHOWN_RUNS }),
    throwOnError: false,
  }) as { data: PaginatedResponse<RunSummary> | undefined };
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
      <div className="flex flex-wrap items-start justify-between gap-3 pt-4 pb-6">
        <div className="flex flex-col gap-2">
          <div className="flex items-center gap-3">
            <h1 className="text-balance font-normal text-xl tracking-tight">
              {schedule.name}
            </h1>
            <ScheduleStatus schedule={schedule} />
          </div>
          {schedule.paused_at && schedule.pause_reason ? (
            <p className="text-muted-foreground text-sm">
              Paused: {schedule.pause_reason}
            </p>
          ) : null}
        </div>
        <div className="flex gap-2">
          {mayStart ? (
            <Button
              disabled={!isHydrated}
              onClick={() => setDialog("edit")}
              variant="outline"
            >
              <HugeiconsIcon
                className="mr-1.5 size-3.5"
                icon={PencilEditIcon}
              />
              Edit
            </Button>
          ) : null}
          {canStop && !schedule.paused_at ? (
            <Button
              disabled={!isHydrated}
              onClick={() => setDialog("pause")}
              variant="outline"
            >
              <HugeiconsIcon
                className="mr-1.5 size-3.5"
                icon={PauseActionIcon}
              />
              Pause
            </Button>
          ) : null}
          {mayStart && schedule.paused_at ? (
            <Button
              disabled={!isHydrated || resumeSchedule.isPending}
              onClick={() => resumeSchedule.mutate({ id })}
              variant="outline"
            >
              <HugeiconsIcon
                className="mr-1.5 size-3.5"
                icon={PlayActionIcon}
              />
              Resume
            </Button>
          ) : null}
          {canStop ? (
            <Button
              disabled={!isHydrated || deleteSchedule.isPending}
              onClick={() => setDialog("delete")}
              variant="destructive"
            >
              <HugeiconsIcon className="mr-1.5 size-3.5" icon={TrashIcon} />
              Delete
            </Button>
          ) : null}
        </div>
      </div>

      <div className="flex flex-col gap-6">
        <Card>
          <CardHeader>
            <CardTitle className="font-medium text-sm">Configuration</CardTitle>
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
              <DescriptionTerm>When the run before still runs</DescriptionTerm>
              <DescriptionDetails>
                {OVERLAP_LABELS[schedule.overlap_policy]}
              </DescriptionDetails>
              <DescriptionTerm>Next fire</DescriptionTerm>
              <DescriptionDetails>
                <NextFire schedule={schedule} />
              </DescriptionDetails>
              <DescriptionTerm>Last run</DescriptionTerm>
              <DescriptionDetails>
                {schedule.last_run_id ? (
                  <RunLink id={schedule.last_run_id} />
                ) : (
                  "-"
                )}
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

        <div>
          <h2 className="pb-2.5 font-normal text-lg">Runs it started</h2>
          <ResourceGrid
            columns={createRunColumns().filter(
              (column) => column.id !== "select" && column.id !== "actions"
            )}
            empty={{
              icon: ActivityIcon,
              title: "No runs found",
              description: "This schedule has started no run yet.",
            }}
            label="Runs it started"
            rows={runs?.data ?? []}
          />
        </div>
      </div>

      {dialog === "edit" ? (
        <ScheduleFormDialog kinds={kinds} onClose={close} schedule={schedule} />
      ) : null}
      {dialog === "pause" ? (
        <PauseScheduleDialog onClose={close} schedule={schedule} />
      ) : null}
      <ConfirmDelete
        description="It starts no more runs. Runs that it started stay, with its name."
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
