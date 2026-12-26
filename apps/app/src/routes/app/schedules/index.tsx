import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import {
  NativeSelect,
  NativeSelectOption,
} from "@setluca/ui/components/native-select";
import { Shell } from "@setluca/ui/components/shell";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute, Link } from "@tanstack/react-router";
import { zodValidator } from "@tanstack/zod-adapter";
import { useState } from "react";
import { z } from "zod/v4";
import { ConfirmDelete } from "@/components/common/confirm-delete";
import { CursorPagination } from "@/components/common/cursor-pagination";
import ErrorComponent from "@/components/common/error-component";
import NoProjectState from "@/components/common/no-project-state";
import { PageHeading } from "@/components/common/page-heading";
import { ResourceGrid } from "@/components/common/resource-grid";
import { SearchField } from "@/components/common/search-field";
import TablePageSkeleton from "@/components/common/table-page-skeleton";
import { withHistory, withTargetNames } from "@/components/run-history/columns";
import { RunHistoryProvider } from "@/components/run-history/list-history";
import { TargetNames } from "@/components/run-history/target-names";
import { deleteScheduleText } from "@/components/schedules/code-schedule";
import { NextRuns } from "@/components/schedules/next-runs";
import { PauseScheduleDialog } from "@/components/schedules/pause-schedule-dialog";
import { ScheduleFormDialog } from "@/components/schedules/schedule-form-dialog";
import { createScheduleColumns } from "@/components/tables/schedules-columns";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { PaginatedResponse, Schedule } from "@/hooks/api/types";
import {
  schedulesQueryOptions,
  useDeleteSchedule,
  useResumeSchedule,
} from "@/hooks/api/use-schedules";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import { useCursorPagination } from "@/hooks/use-cursor-pagination";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { usePermissionGatedCreateQuery } from "@/hooks/use-permission-gated-create-query";
import { CalendarIcon, PlusIcon } from "@/lib/icons";
import { withPublicTarget } from "@/lib/public-id";
import { scheduleResourcePermissions } from "@/lib/resource-permissions";
import { seo } from "@/lib/seo";
import { RUN_KIND_LABELS, RUN_KINDS } from "@/lib/status";
import type { AppRouteContext } from "@/routes/app/layout";

const DEFAULT_PAGE_SIZE = 20;

const createSearchSchema = z.preprocess(
  (value) => (value == null ? undefined : String(value)),
  z.string().optional()
);

export const searchSchema = z
  .object({
    query: z.string().optional(),
    kind: z.enum(RUN_KINDS).optional().catch(undefined),
    /** The job, the pipeline or the workflow whose schedules to show. */
    target: z.string().optional(),
    cursor: z.string().optional(),
    perPage: z.coerce.number().optional(),
    create: createSearchSchema,
  })
  .transform(withPublicTarget);

export const Route = createFileRoute("/app/schedules/")({
  validateSearch: zodValidator(searchSchema),
  loaderDeps: ({ search }) => ({
    limit: search.perPage ?? DEFAULT_PAGE_SIZE,
    cursor: search.cursor,
    kind: search.kind,
    target_id: search.target,
  }),
  loader: async ({ context, deps }) => {
    const { session } = context as AppRouteContext;
    const hasProject = !!session.user.activeProjectId;
    if (hasProject) {
      await context.queryClient.ensureQueryData(schedulesQueryOptions(deps));
    }
    return { hasProject, session };
  },
  head: () => ({ meta: seo({ title: "Schedules" }) }),
  pendingComponent: TablePageSkeleton,
  errorComponent: ErrorComponent,
  component: SchedulesPage,
});

type OpenDialog =
  | { name: "create" }
  | { name: "edit" | "pause" | "delete"; schedule: Schedule };

function SchedulesPage() {
  usePageEvent("schedules_list_viewed");
  const { hasProject, session } = Route.useLoaderData();
  const search = Route.useSearch();
  const navigate = Route.useNavigate();
  const isHydrated = useIsHydrated();
  const pagination = useCursorPagination(
    { cursor: search.cursor, perPage: search.perPage },
    navigate
  );
  const [dialog, setDialog] = useState<OpenDialog | null>(null);
  const resumeSchedule = useResumeSchedule();
  const deleteSchedule = useDeleteSchedule();
  const { isReady: permissionsReady, permissions } = useProjectPermissions(
    session.user.activeProjectId
  );
  const { canCreate, canStart, canStop, kinds } =
    scheduleResourcePermissions(permissions);

  usePermissionGatedCreateQuery({
    canCreate,
    create: search.create,
    isReady: permissionsReady,
    navigate,
    openCreateDialog: () => setDialog({ name: "create" }),
  });

  const { data } = useQuery({
    ...schedulesQueryOptions({
      limit: pagination.perPage,
      cursor: pagination.cursor,
      kind: search.kind,
      target_id: search.target,
    }),
    enabled: hasProject,
  });

  if (!hasProject) {
    return (
      <Shell>
        <PageHeading
          description="Start a job, a pipeline or a workflow at fixed times."
          title="Schedules"
        />
        <NoProjectState user={session.user} />
      </Shell>
    );
  }

  const page = data as PaginatedResponse<Schedule> | undefined;
  const query = search.query?.trim().toLowerCase();
  const schedules = (page?.data ?? []).filter(
    (schedule) =>
      !query ||
      [schedule.name, schedule.cron, schedule.target.id].some((value) =>
        value.toLowerCase().includes(query)
      )
  );
  const close = () => setDialog(null);

  return (
    <Shell>
      <PageHeading
        actions={
          canCreate ? (
            <Button
              render={
                <Link
                  search={(prev) => ({ ...prev, create: "1" })}
                  to="/app/schedules"
                />
              }
              variant="brand-solid"
            >
              <HugeiconsIcon className="size-4" icon={PlusIcon} />
              Create schedule
            </Button>
          ) : null
        }
        description="Start a job, a pipeline or a workflow at fixed times."
        title="Schedules"
      />
      <div className="flex flex-wrap items-center gap-3 pb-2.5">
        <SearchField
          onQueryChange={(query) =>
            navigate({ search: (prev) => ({ ...prev, query }) })
          }
          placeholder="Search schedules"
          query={search.query}
        />
        <NativeSelect
          aria-label="Kind"
          className="w-40"
          disabled={!isHydrated}
          onChange={(event) =>
            navigate({
              search: (prev) => ({
                ...prev,
                kind: RUN_KINDS.find((kind) => kind === event.target.value),
                target: undefined,
                cursor: undefined,
              }),
            })
          }
          value={search.kind ?? ""}
        >
          <NativeSelectOption value="">All kinds</NativeSelectOption>
          {RUN_KINDS.map((kind) => (
            <NativeSelectOption key={kind} value={kind}>
              {RUN_KIND_LABELS[kind]}
            </NativeSelectOption>
          ))}
        </NativeSelect>
        {search.target ? (
          <Button
            onClick={() =>
              navigate({
                search: (prev) => ({
                  ...prev,
                  target: undefined,
                  cursor: undefined,
                }),
              })
            }
            variant="secondary"
          >
            Show every target
          </Button>
        ) : null}
      </div>

      <RunHistoryProvider enabled={!!page} source="schedule">
        <TargetNames
          kinds={[...new Set(schedules.map(({ target }) => target.kind))]}
        >
          <NextRuns schedules={schedules} />
          <ResourceGrid
            columns={withHistory(
              withTargetNames(
                createScheduleColumns({
                  canStart,
                  canStop,
                  onDelete: (schedule) =>
                    setDialog({ name: "delete", schedule }),
                  onEdit: (schedule) => setDialog({ name: "edit", schedule }),
                  onPause: (schedule) => setDialog({ name: "pause", schedule }),
                  onResume: ({ id }) => resumeSchedule.mutate({ id }),
                })
              ),
              { after: "next_fire_at", marksOnly: true }
            )}
            empty={{
              icon: CalendarIcon,
              onClearFilters:
                query || search.kind || search.target
                  ? () =>
                      navigate({
                        search: (prev) => ({
                          ...prev,
                          query: undefined,
                          kind: undefined,
                          target: undefined,
                          cursor: undefined,
                        }),
                      })
                  : undefined,
              title: "No schedules yet",
              description:
                "Create one to start a job, a pipeline or a workflow at set times. One target can have several.",
            }}
            footer={
              <CursorPagination
                cursor={{
                  pageSize: pagination.perPage,
                  hasMore: page?.has_more ?? false,
                  canGoBack: pagination.canGoBack,
                  onNext: () => {
                    if (page?.next_cursor) {
                      pagination.goNext(page.next_cursor);
                    }
                  },
                  onPrev: pagination.goPrev,
                  onPageSizeChange: pagination.setPerPage,
                }}
                rowCount={schedules.length}
              />
            }
            label="Schedules"
            onRowClick={({ id }) =>
              navigate({ to: "/app/schedules/$id", params: { id } })
            }
            rows={schedules}
          />
        </TargetNames>
      </RunHistoryProvider>

      {dialog?.name === "create" ? (
        <ScheduleFormDialog
          kinds={kinds}
          onClose={close}
          target={
            search.kind && search.target && kinds.includes(search.kind)
              ? { kind: search.kind, id: search.target }
              : undefined
          }
        />
      ) : null}
      {dialog?.name === "edit" ? (
        <ScheduleFormDialog
          kinds={kinds}
          onClose={close}
          schedule={dialog.schedule}
        />
      ) : null}
      {dialog?.name === "pause" ? (
        <PauseScheduleDialog onClose={close} schedule={dialog.schedule} />
      ) : null}
      <ConfirmDelete
        description={deleteScheduleText(
          dialog?.name === "delete" ? dialog.schedule : undefined
        )}
        onClose={close}
        onConfirm={() => {
          if (dialog?.name === "delete") {
            deleteSchedule.mutate({ id: dialog.schedule.id });
          }
        }}
        open={dialog?.name === "delete"}
        title="Delete schedule?"
      />
    </Shell>
  );
}
