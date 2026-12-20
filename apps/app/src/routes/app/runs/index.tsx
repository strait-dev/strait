import { HugeiconsIcon } from "@hugeicons/react";
import { Checkbox } from "@strait/ui/components/checkbox";
import {
  DataGrid,
  DataGridContainer,
  DataGridScrollArea,
  DataGridSelectionBar,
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
  NativeSelect,
  NativeSelectOption,
} from "@strait/ui/components/native-select";
import { Shell } from "@strait/ui/components/shell";
import { StatusBadge } from "@strait/ui/components/status-badge";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import {
  getCoreRowModel,
  getFilteredRowModel,
  getSortedRowModel,
} from "@tanstack/react-table";
import { zodValidator } from "@tanstack/zod-adapter";
import { useState } from "react";
import { z } from "zod/v4";
import { CursorPagination } from "@/components/common/cursor-pagination";
import ErrorComponent from "@/components/common/error-component";
import { FacetedStatusFilter } from "@/components/common/faceted-status-filter";
import NoProjectState from "@/components/common/no-project-state";
import { SearchField } from "@/components/common/search-field";
import TablePageSkeleton from "@/components/common/table-page-skeleton";
import RunDetailSheet from "@/components/dashboard/run-detail-sheet";
import {
  getResourceTableInitialState,
  RESOURCE_TABLE_CLASS_NAMES,
  RESOURCE_TABLE_EMPTY_CLASS_NAME,
} from "@/components/tables/resource-table";
import { createRunColumns } from "@/components/tables/runs-columns";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type {
  PaginatedResponse,
  RunFilter,
  RunStatus,
  RunSummary,
} from "@/hooks/api/types";
import {
  runsQueryOptions,
  useCancelRun,
  useReplayRun,
} from "@/hooks/api/use-runs";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import { useAppReactTable } from "@/hooks/use-app-react-table";
import { useCursorPagination } from "@/hooks/use-cursor-pagination";
import { useHydratedTableData } from "@/hooks/use-hydrated-table-data";
import { ActivityIcon, EyeIcon, RefreshIcon, XCircleIcon } from "@/lib/icons";
import { withPublicTarget } from "@/lib/public-id";
import { canReplayRun } from "@/lib/resource-permissions";
import { runEnded, runFailed } from "@/lib/run-status";
import { seo } from "@/lib/seo";
import { RUN_KIND_LABELS, RUN_KINDS, RUN_STATUS_OPTIONS } from "@/lib/status";
import { useInteractiveRowClickGuard } from "@/lib/table-interactions";
import type { AppRouteContext } from "@/routes/app/layout";

const runStatusesSchema = z
  .preprocess(
    (value) => (typeof value === "string" ? [value] : value),
    z.array(z.enum(RUN_STATUS_OPTIONS)).optional()
  )
  .catch(undefined);

export const searchSchema = z
  .object({
    query: z.string().optional(),
    kind: z.enum(RUN_KINDS).optional().catch(undefined),
    target: z.string().optional(),
    status: runStatusesSchema,
    /** Also the runs that another run started. */
    nested: z.boolean().optional().catch(undefined),
    cursor: z.string().optional(),
    perPage: z.coerce.number().optional(),
  })
  .transform(withPublicTarget);

export const Route = createFileRoute("/app/runs/")({
  validateSearch: zodValidator(searchSchema),
  loaderDeps: ({ search }) => ({
    limit: search.perPage ?? 20,
    cursor: search.cursor,
    filter: runFilter(search),
  }),
  loader: async ({ context, deps }) => {
    const { session } = context as AppRouteContext;
    const hasProject = !!session.user.activeProjectId;
    if (hasProject) {
      await context.queryClient.ensureQueryData(
        runsQueryOptions({
          ...deps.filter,
          limit: deps.limit,
          cursor: deps.cursor,
        })
      );
    }
    return { hasProject, session };
  },
  head: () => ({ meta: seo({ title: "Runs" }) }),
  pendingComponent: TablePageSkeleton,
  errorComponent: ErrorComponent,
  component: RunsPage,
});

const EMPTY_ARRAY: never[] = [];

function getRunSummary(runs: RunSummary[]) {
  const ended = runs.filter((run) => runEnded(run.status)).length;
  const succeeded = runs.filter((run) => run.status === "completed").length;
  const failed = runs.filter((run) => runFailed(run.status)).length;
  return {
    succeeded,
    failed,
    active: runs.length - ended,
    successRate: ended > 0 ? Math.round((succeeded / ended) * 100) : null,
  };
}

/** The part of the page's address that the API filters by. */
function runFilter(search: z.infer<typeof searchSchema>): RunFilter {
  return {
    kind: search.kind,
    target_id: search.target,
    statuses: search.status,
    // A step of a pipeline is a run too. The list leaves those out until asked.
    top_level: search.nested ? undefined : true,
  };
}

function RunsPage() {
  const rowClickGuard = useInteractiveRowClickGuard();
  const { hasProject, session } = Route.useLoaderData();
  const search = Route.useSearch();
  usePageEvent("runs_list_viewed", {
    has_query: !!search.query,
    has_status_filter: (search.status?.length ?? 0) > 0,
    status_filter_count: search.status?.length ?? 0,
  });
  const navigate = Route.useNavigate();
  const pagination = useCursorPagination(
    { cursor: search.cursor, perPage: search.perPage },
    navigate
  );
  const { data } = useQuery({
    ...runsQueryOptions({
      ...runFilter(search),
      limit: pagination.perPage,
      cursor: pagination.cursor,
    }),
    enabled: hasProject,
  });
  const [selectedRun, setSelectedRun] = useState<RunSummary | null>(null);
  const [sheetOpen, setSheetOpen] = useState(false);
  const replayRun = useReplayRun();
  const cancelRun = useCancelRun();
  const { permissions } = useProjectPermissions(session.user.activeProjectId);

  const [rowSelection, setRowSelection] = useState<Record<string, boolean>>({});
  const selectedStatuses = search.status ?? EMPTY_ARRAY;

  const typed = data as PaginatedResponse<RunSummary> | undefined;
  const filteredData = (() => {
    let runs = hasProject ? (typed?.data ?? []) : [];
    const query = search.query?.trim().toLowerCase();
    if (query) {
      runs = runs.filter((run) =>
        [run.id, run.target.id, run.status, run.error, run.triggered_by]
          .filter(Boolean)
          .some((value) => value?.toLowerCase().includes(query))
      );
    }
    return runs;
  })();
  const tableData = useHydratedTableData(filteredData);

  const summary = getRunSummary(filteredData);

  const table = useAppReactTable({
    data: tableData.data,
    columns: createRunColumns({
      onView: (run) => {
        setSelectedRun(run);
        setSheetOpen(true);
      },
      canReplay: (run) => canReplayRun(permissions, run),
      onReplay: (run) => replayRun.mutate({ run_id: run.id }),
      onCancel: permissions.canWriteRuns
        ? (run) => cancelRun.mutate({ run_id: run.id })
        : undefined,
    }),
    getCoreRowModel: getCoreRowModel(),
    getFilteredRowModel: getFilteredRowModel(),
    getSortedRowModel: getSortedRowModel(),
    manualPagination: true,
    enableRowSelection: true,
    initialState: getResourceTableInitialState(),
    onRowSelectionChange: setRowSelection,
    state: { globalFilter: search.query ?? "", rowSelection },
    onGlobalFilterChange: (query) =>
      navigate({
        search: (prev) => ({
          ...prev,
          query: query || undefined,
          cursor: undefined,
        }),
      }),
    getRowId: (row) => row.id,
  });

  const selectedRuns = filteredData.filter((run) => rowSelection[run.id]);
  const replayable = selectedRuns.filter(
    (run) => runEnded(run.status) && canReplayRun(permissions, run)
  );
  const cancelable = permissions.canWriteRuns
    ? selectedRuns.filter((run) => !runEnded(run.status))
    : [];

  function handleStatusFiltersChange(statuses: string[]) {
    navigate({
      search: (prev) => ({
        ...prev,
        status: statuses.length > 0 ? (statuses as RunStatus[]) : undefined,
        cursor: undefined,
      }),
    });
  }

  function handleRowClick(run: RunSummary) {
    setSelectedRun(run);
    setSheetOpen(true);
  }

  const emptyState = hasProject ? (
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
          No run matches. Trigger a job, a pipeline or a workflow to start one.
        </EmptyDescription>
      </EmptyHeader>
    </Empty>
  ) : (
    <NoProjectState user={session.user} />
  );

  return (
    <Shell>
      <h1 className="sr-only">Runs</h1>
      {filteredData.length > 0 && (
        <div className="flex flex-wrap items-center gap-4 pb-3 text-sm">
          <span className="text-muted-foreground">
            {filteredData.length} run{filteredData.length === 1 ? "" : "s"}
          </span>
          <span className="flex items-center gap-1.5">
            <StatusBadge dotOnly size="xs" status="completed" />
            <span className="tabular-nums">{summary.succeeded}</span>
            <span className="text-muted-foreground">succeeded</span>
          </span>
          <span className="flex items-center gap-1.5">
            <StatusBadge dotOnly size="xs" status="failed" />
            <span className="tabular-nums">{summary.failed}</span>
            <span className="text-muted-foreground">failed</span>
          </span>
          <span className="flex items-center gap-1.5">
            <StatusBadge dotOnly size="xs" status="running" />
            <span className="tabular-nums">{summary.active}</span>
            <span className="text-muted-foreground">not ended</span>
          </span>
          {summary.successRate !== null && (
            <span className="ml-auto text-muted-foreground">
              <span className="font-medium text-foreground tabular-nums">
                {summary.successRate}%
              </span>{" "}
              success rate
            </span>
          )}
        </div>
      )}

      <div className="flex flex-wrap items-center gap-3 pb-2.5">
        <SearchField
          onQueryChange={(query) =>
            navigate({
              search: (prev) => ({ ...prev, query, cursor: undefined }),
            })
          }
          placeholder="Search runs"
          query={search.query}
        />

        <FacetedStatusFilter
          onChange={handleStatusFiltersChange}
          options={RUN_STATUS_OPTIONS.map((status) => ({
            label: status,
            value: status,
          }))}
          values={selectedStatuses}
        />

        <NativeSelect
          aria-label="Kind"
          className="w-40"
          disabled={!tableData.isHydrated}
          onChange={(event) => {
            const kind = RUN_KINDS.find(
              (known) => known === event.target.value
            );
            navigate({
              search: (prev) => ({ ...prev, kind, cursor: undefined }),
            });
          }}
          value={search.kind ?? ""}
        >
          <NativeSelectOption value="">All kinds</NativeSelectOption>
          {RUN_KINDS.map((kind) => (
            <NativeSelectOption key={kind} value={kind}>
              {RUN_KIND_LABELS[kind]}
            </NativeSelectOption>
          ))}
        </NativeSelect>

        <label
          className="flex shrink-0 items-center gap-2 text-sm"
          htmlFor="runs-nested"
        >
          <Checkbox
            checked={!!search.nested}
            disabled={!tableData.isHydrated}
            id="runs-nested"
            onCheckedChange={(checked) =>
              navigate({
                search: (prev) => ({
                  ...prev,
                  nested: checked ? true : undefined,
                  cursor: undefined,
                }),
              })
            }
          />
          Include runs started by other runs
        </label>
      </div>

      <section aria-label="Runs" onClickCapture={rowClickGuard.onClickCapture}>
        <DataGrid
          emptyMessage={emptyState}
          loading={tableData.isLoading}
          onRowClick={rowClickGuard.guardRowClick(handleRowClick)}
          recordCount={
            tableData.isHydrated ? table.getRowModel().rows.length : 0
          }
          table={table}
          tableClassNames={RESOURCE_TABLE_CLASS_NAMES}
        >
          <DataGridContainer>
            <DataGridScrollArea>
              <DataGridTable />
            </DataGridScrollArea>
          </DataGridContainer>
          <CursorPagination
            cursor={{
              pageSize: pagination.perPage,
              hasMore: typed?.has_more ?? false,
              canGoBack: pagination.canGoBack,
              onNext: () => {
                if (typed?.next_cursor) {
                  pagination.goNext(typed.next_cursor);
                }
              },
              onPrev: pagination.goPrev,
              onPageSizeChange: pagination.setPerPage,
            }}
            table={table}
          />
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
      </section>

      <RunDetailSheet
        onOpenChange={setSheetOpen}
        open={sheetOpen}
        permissions={permissions}
        run={selectedRun}
      />
    </Shell>
  );
}
